# Copyright (c) 2026 Workflow Controller Contributors
#
# Licensed under the MIT License (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://opensource.org/licenses/MIT
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""单会话的状态、输入与计时，不持有宿主或存储。"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
from enum import Enum
from typing import TYPE_CHECKING, Protocol, Self

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

logger = logging.getLogger(__name__)


class RunningDriver(Protocol):
    """暂停和停止只操作发起时绑定的驱动。"""

    async def stop(self) -> None:
        """请求停止。"""

    async def kill(self) -> None:
        """回收剩余进程。"""


async def _terminate(driver: RunningDriver | None) -> None:
    """停止报错时仍尝试回收。"""
    if driver is not None:
        try:
            await driver.stop()
        finally:
            await driver.kill()


class SessionState(Enum):
    """会话可见状态。"""

    CREATING = "creating"
    IDLE = "idle"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    STOPPED = "stopped"
    FAILED = "failed"
    WAITING_RETRY = "waiting_retry"  # set during the 10-minute wait window
    # between reviewer dead-loop detection
    # and worker --resume. See design.md §11.


class SessionControl:
    """宿主直接在同一实例上增加配置和驱动适配。"""

    def __init__(self, session_id: str) -> None:
        """会话控制与人工输入各持自己的锁。"""
        self.id = session_id
        self.control_lock = asyncio.Lock()
        self.generation = 0
        self.activated = False
        self.discarded = False
        self._state: SessionState = SessionState.IDLE
        # 状态迁移钩子：任意 SessionState 变化时同步回调（发射方负责进总线）
        self._state_change_hook: Callable[[str, SessionState, SessionState], None] | None = None
        self._outcome_emitter: Callable[[Self, str], Awaitable[None]] | None = None
        self.pause_requested: bool = False
        self.pause_event: asyncio.Event = asyncio.Event()
        self.pause_event.set()

        # 实际运行时长记账（超时预算按此计，暂停/等待不消耗）：
        # active_seconds = 历史累计；_active_since = 当前运行段起点（None=未在跑）。
        # 由 loop 在 query 前后与 pause/stop 时结算；持久化进 sessions 表，
        # 后端重启 resume 后余额不丢。
        self.active_seconds: float = 0.0
        self._active_since: float | None = None

        self._manual_prompt_queue: asyncio.Queue[str] = asyncio.Queue()
        self._manual_prompt_lock = asyncio.Lock()
        self._feedback_prompt_queue: asyncio.Queue[str] = asyncio.Queue()
        self._stop_requested: bool = False
        # 标记下次 query 是暂停后的恢复轮。
        self._resume_next: bool = False
        # 首轮被中途取消且零事件（prompt 未进 sdk 会话）——恢复轮须重发
        # 初始 prompt 而非无上下文的「请继续你之前的工作。」
        self._resume_reprompt: bool = False
        # loop 当前 iteration（每轮由 LoopEngine 更新，供 UI 显示 iter X/Y）
        self.current_iteration: int = 0
        # Set by stop() to distinguish user-initiated stop from auth-switch
        # restart (LoopEngine treats them differently). Defaults to "user_stop".
        self.last_stop_reason: str | None = "user_stop"

        self.loop_status: str = "yes"
        self.stop_reason: str | None = None
        self.loop_hold: str | None = None
        self.result: str | None = "fail"

    @property
    def state(self) -> SessionState:
        return self._state

    @state.setter
    def state(self, new_state: SessionState) -> None:
        old = self._state
        if new_state == old:
            return
        self._state = new_state
        hook = self._state_change_hook
        if hook is not None:
            try:
                hook(self.id, old, new_state)
            except Exception:
                logger.exception("state 迁移钩子失败（session=%s）", self.id)

    @property
    def stop_requested(self) -> bool:
        """用户停止请求是否处理中（stop() 置位；play/resume/reset 清除）。"""
        return self._stop_requested

    @property
    def resume_next(self) -> bool:
        """下次 query 是否续用既有 sdk 会话（--session 恢复上下文）。"""
        return self._resume_next

    def set_state_change_hook(
        self,
        hook: Callable[[str, SessionState, SessionState], None] | None,
    ) -> None:
        """状态迁移钩子（同步，每 session 一个，重复安装覆盖）。"""
        self._state_change_hook = hook

    def set_outcome_emitter(
        self,
        emitter: Callable[[Self, str], Awaitable[None]] | None,
    ) -> None:
        """终态结局发射器（async (session, kind) -> None）。"""
        self._outcome_emitter = emitter

    async def emit_outcome(self: Self, kind: str) -> None:
        """终态路径发射结构化结局；未装发射器时 no-op。"""
        emitter = self._outcome_emitter
        if emitter is not None:
            await emitter(self, kind)

    # ── 运行时长记账（超时预算按实际运行计，暂停不消耗）─────────────
    def start_active(self) -> None:
        """进入运行段（loop 每轮 query 前、gate_question 拿到人工答复后调用；幂等）。"""
        if self._active_since is None:
            self._active_since = time.monotonic()

    def settle_active(self) -> None:
        """结算当前运行段到累计值（query 结束/暂停/停止、gate_question 等人工答复前调用；幂等）。"""
        if self._active_since is not None:
            self.active_seconds += time.monotonic() - self._active_since
            self._active_since = None

    def active_elapsed(self) -> float:
        """已用运行时长 = 历史累计 + 进行中运行段（只读，不冻结也不结算）。

        挂死的 query 不会有人 settle，核对方必须经此取实时值，否则预算永不耗尽。
        """
        if self._active_since is None:
            return self.active_seconds
        return self.active_seconds + (time.monotonic() - self._active_since)

    async def finish(self, reason: str, outcome: str, driver: RunningDriver | None) -> None:
        """显式停止总是发结局，即使之前已暂停。"""
        self.last_stop_reason = reason
        self._stop_requested = True
        self.settle_active()  # 停止结算：已运行时长定格（超时续跑判断用）
        self.state = SessionState.STOPPED
        self.loop_status = "no"
        self.stop_reason = "user_pause" if reason == "user_stop" else reason
        self.loop_hold = None
        await _terminate(driver)
        # 显式停止始终发结局（STOPPED 是独立事实）；kind 按停止意图消歧
        await self.emit_outcome(outcome)

    async def suspend(self, driver: RunningDriver | None) -> None:
        """暂停即冻结时间，重复暂停不重复发结局。"""
        was_terminal = self.loop_status == "no"
        self.pause_requested = True
        self.pause_event.clear()
        self.settle_active()  # 暂停即冻结：等待期不计入超时预算
        self.state = SessionState.IDLE
        self.loop_status = "no"
        self.stop_reason = "user_pause"
        self.loop_hold = None
        await _terminate(driver)
        # 已终态再暂停不重复发（loop 侧已发过同类结局）
        if not was_terminal:
            await self.emit_outcome("paused")

    async def play(self) -> None:
        """开始新执行段。"""
        self._reset_execution_segment()

    async def resume(self) -> None:
        """接续已记录的运行时会话，缺少 ID 时启动新的运行时会话。"""
        self._resume_next = True
        self._reset_execution_segment()

    async def inject_prompt(self, prompt: str) -> None:
        """人工输入清除尚未消费的反馈。"""
        while not self._feedback_prompt_queue.empty():
            self._feedback_prompt_queue.get_nowait()
        await self._manual_prompt_queue.put(prompt)

    async def inject_feedback(self, feedback: str) -> None:
        """程序化反馈入队（FIFO，不释放问句停等）。"""
        await self._feedback_prompt_queue.put(feedback)

    @property
    def is_query_active(self) -> bool:
        """查询计时段是否仍在运行。"""
        return self._active_since is not None

    @asynccontextmanager
    async def manual_prompt_guard(self):
        """串行处理同一会话的人工发送。"""
        async with self._manual_prompt_lock:
            yield

    async def poll_manual_prompt(self) -> str | None:
        """取出一条待处理的人工输入。"""
        try:
            return self._manual_prompt_queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def poll_feedback_prompt(self) -> str | None:
        """非阻塞读取框架反馈（仅供下一轮 prompt 消费）。"""
        try:
            return self._feedback_prompt_queue.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def await_manual_prompt(self) -> str:
        """等待一条人工输入。"""
        return await self._manual_prompt_queue.get()

    async def wait_if_paused(self) -> None:
        """等待暂停标记解除。"""
        if self.pause_requested:
            self.state = SessionState.PAUSED
            await self.pause_event.wait()
            self.state = SessionState.RUNNING

    def clear_stop_request(self) -> None:
        """清除用户停止请求标记（auth-switch 恢复等继续运行路径用）。"""
        self._stop_requested = False

    def mark_resume_next(self) -> None:
        """置位「下次 query 续用既有 sdk 会话」（编排预设 / 暂停恢复）。"""
        self._resume_next = True

    def clear_resume_next(self) -> None:
        """清除续会话标记（恢复分支消费后调用）。"""
        self._resume_next = False

    def consume_resume_reprompt(self) -> bool:
        """取走「恢复轮须重发初始 prompt」标记（读并复位）。"""
        flag = self._resume_reprompt
        self._resume_reprompt = False
        return flag

    def set_resume_reprompt(self, flag: bool) -> None:
        """设置「恢复轮须重发初始 prompt」标记（query 收尾路径结算）。"""
        self._resume_reprompt = flag

    def _reset_execution_segment(self) -> None:
        """按新执行段重置控制标志与状态：超时预算从零计，不沿用上一段耗时。"""
        self.pause_requested = False
        self.pause_event.set()
        self._stop_requested = False
        self.last_stop_reason = None
        self.state = SessionState.RUNNING
        self.loop_status = "yes"
        self.stop_reason = None
        self.result = None
        self.active_seconds = 0.0
        self._active_since = None

    def checkpoint(self) -> Callable[[], None]:
        """仅在激活窗口暂存原执行段，失败且排空后恢复。"""
        state, status, reason = self.state, self.loop_status, self.stop_reason
        hold, result, last = self.loop_hold, self.result, self.last_stop_reason
        paused, stopped, resume = self.pause_requested, self._stop_requested, self._resume_next
        reprompt, elapsed = self._resume_reprompt, self.active_seconds
        iteration = self.current_iteration

        def restore() -> None:
            """执行资源已释放，暂停时钟和原停止原因保持不变。"""
            self.pause_requested, self._stop_requested, self._resume_next = paused, stopped, resume
            if paused:
                self.pause_event.clear()
            else:
                self.pause_event.set()
            self._resume_reprompt, self.active_seconds = reprompt, elapsed
            self.current_iteration = iteration
            self.loop_hold, self.result, self.last_stop_reason = hold, result, last
            self.loop_status, self.stop_reason = status, reason
            self.state = state

        return restore

    def restore_loop(self, state: str, status: str | None, reason: str | None) -> None:
        """进程重启后无存活循环，崩溃时正在执行的会话可继续。"""
        if state.lower() == "running":
            self.loop_status = "no"
            self.stop_reason = "user_pause"
        else:
            self.loop_status = status or "no"
            self.stop_reason = reason
