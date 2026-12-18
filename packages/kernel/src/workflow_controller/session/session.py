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

from __future__ import annotations

import logging
import os
import traceback
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from workflow_controller.config.settings import SessionConfig
from workflow_controller.kernel.core.session.state import SessionControl
from workflow_controller.kernel.core.session.state import SessionState as SessionState
from workflow_controller.kernel.core.session.turn import closing_stream
from workflow_controller.session.events import Event, EventType, outcome_kind_for_reason

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine

    from workflow_controller.core.auth_rotator import AuthRotator
    from workflow_controller.core.loop import LoopStatus
    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.protocol import Driver, SubscriptionBinding

logger = logging.getLogger(__name__)


# New design: simplified states (will replace SessionState in future)
# For now, keep both for backward compatibility
class SessionStateNew(Enum):
    IDLE = "idle"
    RUNNING = "running"


class Session(SessionControl):
    def __init__(
        self,
        session_id: str | None = None,
        name: str = "unnamed",
        role: str = "worker",
        config: SessionConfig | None = None,
    ) -> None:
        super().__init__(session_id or uuid4().hex[:12])
        self.default_runtime: str | None = None
        self.name: str = name
        self.role: str = role
        self.config: SessionConfig = config or SessionConfig(name=name, role=role)
        self.native_session_id: str | None = None
        self.created_at: datetime = datetime.now(tz=UTC)
        self.last_activity: datetime = datetime.now(tz=UTC)

        self.waiting_for_auto_reply_fallback = False
        self._driver: Driver | None = None
        # P2 fix: record real LoopStatus so callers can distinguish
        # COMPLETED vs MANUAL_STOP vs MAX_ITERATIONS (all of which map to
        # SessionState.COMPLETED via Orchestrator._run_session).
        self.final_loop_status: LoopStatus | None = None

        # When reviewer returns action="wait_and_retry" (design.md §11),
        # orchestrator schedules a 600s asyncio task to respawn this session
        # via --resume. These two fields drive the UI countdown display and
        # track how many wait_and_retry cycles this session has gone through.
        # retry_scheduled_at is monotonic() + wait_seconds at scheduling time,
        # cleared back to None when the wait task fires or is cancelled.
        self.retry_scheduled_at: float | None = None
        self.retry_count: int = 0

        # Set by Orchestrator at construction. None → spawn inherits os.environ unchanged
        # (legacy behavior). When set, build_env strips/adds ANTHROPIC_API_KEY by mode.
        self._auth_rotator: AuthRotator | None = None

        # In-process driver hooks (PreToolUse/Stop → reviewer). Used by SDK/
        # opencode drivers; CLI driver ignores it (uses the HTTP hook server).
        self._driver_hooks: DriverHooks | None = None
        self._provider_change_callback: Callable[[int, str], Awaitable[None]] | None = None

        # Set by orchestrator when a wait_and_retry spawn fails. Surfaces
        # the underlying exception text so the UI / log show what went wrong.
        # None on healthy sessions.
        self.last_error: str | None = None

        self.birth_handoff_doc: str | None = None

        # Per-plugin metadata (e.g. agent_traceback's birth_traceback: origin
        # session/checkpoint for fork tracking). Generic dict — plugins own
        # their sub-keys; the session model is agnostic.
        self.plugin_metadata: dict[str, dict[str, Any]] = {}

        # staged_pipeline per-stage review channel
        self.pending_stage_review: dict[str, Any] | None = None

        # worker 本轮最后一条 assistant 文本。_decide_stop 在 staged session 上捕获（stop-hook
        # 退化为「让 turn 结束」时顺手存），iteration-boundary 的 per-stage reviewer 读它当 context
        # （判 worker 的汇报与磁盘产物是否一致）。每轮 stop 时覆盖。
        self.last_worker_text: str = ""
        # 当前发给 worker 的完整 iteration prompt；file_provenance 在同步
        # PreToolUse 边界读取，随本地 capture 保存，Session 删除时由插件脱敏。
        self.current_prompt: str = ""

        # staged session 完成信号：on_iteration_boundary 在所有阶段过门禁（k==总）时
        # 置 True。iteration-boundary 闭包读到后，auto 模式 mark_reviewer_let_exit → COMPLETED
        # （staged 不跑整体 reviewer，k==总 + 逐阶段 reviewer 即完成）；manual 模式不 mark，落到
        # manual-prompt 等用户最终拍板。确定性完成，不依赖 evaluator 配置（避免 PassThroughEvaluator
        # 下 k==总 死循环到 max_iterations）。
        self.stages_complete: bool = False

        # 最近一次 per-stage review 审完的阶段索引（done_index）。boundary 用它在下次
        # 门禁触发时跳过已审阶段的重审——worker 被推进后本轮的产物可能还在进行中、
        # disk 上 k 未变，但结构门禁和语义 review 结果仍然有效。 -1 = 未审过。
        self._last_reviewed_stage_index: int = -1

        # iteration gate 反馈（如 per-stage review_stage 的 approve/reject）——gate 返回
        # block 时 loop engine 把 feedback 存到这里，下一轮 prompt 渲染时直接用它当 prompt
        # feedback（不加 "User intervention:" 前缀，它是程序化的，不是人的手工输入）。一轮一清。
        self._pending_gate_feedback: str | None = None

    @property
    def run_id(self) -> str | None:
        """归属的 run（ARCHITECTURE.md「Run 身份」），创建时从 SessionConfig 继承。

        None = 不归属任何 run（普通 session 用法，行为与没有 run 层时完全一致）。
        """
        return self.config.run_id

    @property
    def driver(self) -> Driver | None:
        """当前已安装的 driver（未安装为 None）：供插件读取的只读访问面。"""
        return self._driver

    @property
    def last_reviewed_stage_index(self) -> int:
        """最近一次 per-stage review 审完的阶段索引（-1 = 未审过）。"""
        return self._last_reviewed_stage_index

    @property
    def driver_hooks(self) -> DriverHooks | None:
        """当前会话的 driver hook 组装。"""
        return self._driver_hooks

    def set_auth_rotator(self, rotator: AuthRotator) -> None:
        self._auth_rotator = rotator

    def set_driver_hooks(self, hooks: DriverHooks) -> None:
        self._driver_hooks = hooks

    def set_provider_change_callback(
        self,
        callback: Callable[[int, str], Awaitable[None]],
    ) -> None:
        self._provider_change_callback = callback

    async def prepare_execution(
        self, driver: Driver, binding: SubscriptionBinding | None, config: SessionConfig
    ) -> None:
        """Prepare the same project and effective provider environment used by queries."""
        _, env = self.prepare_model_and_env(driver, config=config)
        await driver.prepare_execution(
            Path(config.cwd) if config.cwd else None,
            provider_binding=binding,
            env=env,
            hooks=self._driver_hooks,
        )

    async def query(self, prompt: str, iteration: int = 1) -> AsyncIterator[Event]:
        if self.pause_requested:
            return
        self.state = SessionState.RUNNING
        self.last_activity = datetime.now(tz=UTC)
        self.current_prompt = prompt

        try:
            await self._apply_resolved_provider()
            binding = self.resolve_query_binding()
            driver = self._create_driver_for_query(iteration)
            model, driver_env = self.prepare_model_and_env(driver)
            self._resume_next = False
            self._driver = driver
            driver_error = ""
            stream = driver.query(
                prompt,
                iteration=iteration,
                session_id=self.id,
                model=model,
                cwd=self.config.cwd if self.config.cwd else None,
                max_turns=self.config.max_turns if self.config.max_turns else None,
                allowed_tools=list(self.config.allowed_tools) if self.config.allowed_tools else [],
                env=driver_env,
                hooks=self._driver_hooks,
                system_prompt=self.config.system_prompt,
                agent_name=getattr(self.config, "agent_name", "") or "",
                **({"provider_binding": binding} if binding is not None else {}),
            )
            async with closing_stream(stream):
                async for event in stream:
                    driver_error = await self._process_query_event(event, driver_error)
                    yield event
        except Exception as e:
            async for error_event in self._emit_query_error(e, iteration):
                yield error_event
        finally:
            self._driver = None

    async def stop(self, reason: str = "user_stop") -> None:
        """按原停止意图映射结局。"""
        await self.finish(reason, outcome_kind_for_reason(reason), self._driver)

    def interrupt_for_auth_switch(self) -> Coroutine[Any, Any, None]:
        """Stop only the active driver so the session runtime can continue.

        Provider rotation is not a Session lifecycle transition: it must not
        set STOPPED, ``loop_status=no`` or the user-stop flag.
        """
        self.last_stop_reason = "auth_switch"
        # Capture now: the coroutine may run after the next iteration has
        # already installed a new driver, which must never be interrupted.
        driver = self._driver

        async def interrupt_driver() -> None:
            if driver is not None:
                try:
                    await driver.stop()
                finally:
                    await driver.kill()

        return interrupt_driver()

    async def pause(self) -> None:
        """暂停并回收当前驱动。"""
        await self.suspend(self._driver)

    def checkpoint(self) -> Callable[[], None]:
        """补充重启重置的宿主字段，回滚不替换会话和配置对象。"""
        restore_control = super().checkpoint()
        native = self.native_session_id
        retry = self.retry_scheduled_at, self.retry_count
        stage = self.pending_stage_review, self.last_worker_text, self.stages_complete
        activity = self.last_activity, self.current_prompt, self.last_error

        def restore() -> None:
            """先恢复宿主字段，再通知控制状态变化。"""
            self.native_session_id = native
            self.retry_scheduled_at, self.retry_count = retry
            self.pending_stage_review, self.last_worker_text, self.stages_complete = stage
            self.last_activity, self.current_prompt, self.last_error = activity
            restore_control()

        return restore

    def reset(self) -> None:
        self.state = SessionState.IDLE
        self.pause_requested = False
        self.pause_event.set()
        self._stop_requested = False
        self.native_session_id = None
        self.retry_scheduled_at = None
        self.retry_count = 0
        self.loop_status = "yes"
        self.stop_reason = None
        self.loop_hold = None
        self.pending_stage_review = None
        self.last_worker_text = ""
        self.stages_complete = False

    # ── loop / orchestrator 的公有访问口（受保护运行态经方法读写）──

    def take_gate_feedback(self) -> str | None:
        """取走 iteration gate 反馈（读并清空；None = 无待注入反馈）。"""
        feedback = self._pending_gate_feedback
        self._pending_gate_feedback = None
        return feedback

    def set_gate_feedback(self, feedback: str) -> None:
        """存 iteration gate 反馈（下一轮 prompt 渲染直接用作 feedback）。"""
        self._pending_gate_feedback = feedback

    def mark_stage_reviewed(self, index: int) -> None:
        """记录最近一次 per-stage review 审完的阶段索引。"""
        self._last_reviewed_stage_index = index

    def prepare_model_and_env(
        self, driver: Driver, *, config: SessionConfig | None = None
    ) -> tuple[str, dict[str, str]]:
        """Prepare the model and environment for a session query or context probe."""
        config = config or self.config
        rotator = self._auth_rotator
        settings = rotator.provider_settings(config.provider_index) if rotator is not None else None
        return driver.prepare_model_and_env(
            config.model or "",
            settings=settings,
            host_env=dict(os.environ),
            env_overrides=config.env_overrides,
        )

    def resolve_query_binding(self) -> SubscriptionBinding | None:
        """Resolve and verify the typed provider binding for this session."""
        binding = (
            self._auth_rotator.resolve_provider_binding(
                self.config.provider_index, recorded_home=self.config.codex_subscription_home
            )
            if self._auth_rotator is not None and self.config.provider_index is not None
            else None
        )
        home = str(binding.home) if binding is not None else None
        if home != self.config.codex_subscription_home:
            raise ValueError("Codex session belongs to a different authentication configuration")
        return binding

    def _create_driver_for_query(self, iteration: int) -> Driver:
        from workflow_controller.driver.factory import create_driver

        # iteration 2+ 默认续同一 claude session（保留上下文，让 loop 多轮无缝 +
        # handoff 有累积前提）；iteration 1 冷启动；_resume_next（用户点 Resume）强制续。
        should_resume = self._resume_next or (iteration > 1 and self.native_session_id is not None)
        resume_id = self.native_session_id if should_resume else None
        return create_driver(
            getattr(self.config, "runtime", None) or self.default_runtime,
            cli_wrapper=getattr(self.config, "cli_wrapper", ""),
            permission_mode=getattr(self.config, "permission_mode", "bypassPermissions"),
            resume=resume_id,
        )

    async def _process_query_event(self, event: Event, driver_error: str) -> str:
        self.last_activity = datetime.now(tz=UTC)
        if event.event_type == EventType.ERROR:
            driver_error = str(event.data.get("error", ""))
        elif (
            self.config.codex_subscription_home
            and event.event_type == EventType.STEP_FINISH
            and not event.data.get("is_error")
        ):
            driver_error = ""
        reason = event.data.get("reason")
        # 用户主动暂停/停止已拥有结局：被它杀掉的 driver 尾部残留的
        # proc_exit 不得再改写成 failed（否则暂停会话无法按 paused 恢复）。
        codex_proc_failed = (
            reason == "proc_exit" and driver_error and bool(self.config.codex_subscription_home)
        )
        if codex_proc_failed and not self.pause_requested and not self.stop_requested:
            reason = "error"
        if event.event_type == EventType.ITERATION_END and reason in ("gate_failed", "error"):
            self.state = SessionState.IDLE if reason == "gate_failed" else SessionState.FAILED
            self.loop_status = "no"
            self.stop_reason = reason
            self.last_error = driver_error or reason.replace("_", " ")
            await self.emit_outcome("failed")
        return driver_error

    async def _apply_resolved_provider(self) -> None:
        """auth_rotator 解析可用 provider 并同步 config（必要时通知回调）。"""
        if self._auth_rotator is None or self.config.provider_index is None:
            return
        from workflow_controller.driver.factory import resolve_runtime

        runtime = resolve_runtime(
            getattr(self.config, "runtime", None), default=self.default_runtime
        )
        provider_index = self._auth_rotator.resolve_available_provider(
            self.config.provider_index,
            runtime=getattr(self.config, "runtime", None) or self.default_runtime,
            recorded_home=self.config.codex_subscription_home,
        )
        if provider_index is None:
            raise RuntimeError("No available provider for session")
        provider = self._auth_rotator.get_provider(provider_index)
        model_stale = not self.config.model_pinned and (
            (bool(provider.model) and provider.model != self.config.model)
            or (runtime == "codex_cli" and not provider.model and bool(self.config.model))
        )
        if provider_index != self.config.provider_index or model_stale:
            self.config.provider_index = provider_index
            if provider.model:
                self.config.model = provider.model
                self.config.model_pinned = False
            elif runtime == "codex_cli" and not self.config.model_pinned:
                self.config.model = ""
                self.config.model_pinned = False
            if self._provider_change_callback is not None:
                await self._provider_change_callback(provider_index, self.config.model or "")

    async def _emit_query_error(self, e: Exception, iteration: int) -> AsyncIterator[Event]:
        """driver 异常收尾：置 IDLE、发 failed 结局、补 ERROR + ITERATION_END。"""
        error_msg = f"{type(e).__name__}: {e!s}"
        logger.exception("Driver query error session=%s type=%s", self.id, type(e).__name__)
        self.state = SessionState.IDLE  # Changed from FAILED to IDLE
        self.loop_status = "no"
        self.stop_reason = "error"
        self.last_error = error_msg
        await self.emit_outcome("failed")
        yield Event.create(
            session_id=self.id,
            iteration=iteration,
            event_type=EventType.ERROR,
            data={
                "error": str(e),
                "error_type": type(e).__name__,
                "traceback": traceback.format_exc()[-500:],
            },
        )
        # driver 异常（如 CLI 非零退出）在 session 层收尾：ERROR 后补
        # ITERATION_END，事件流消费者依赖它判定 query 边界。
        yield Event.create(
            session_id=self.id,
            iteration=iteration,
            event_type=EventType.ITERATION_END,
            data={"reason": "internal_error"},
        )
