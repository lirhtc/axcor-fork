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

"""单会话激活、互斥和运行资源所有权。"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine

    from workflow_controller.kernel.core.session.state import SessionControl

logger = logging.getLogger(__name__)


class Loop(Protocol):
    """上层循环决定何时执行下一轮。"""

    async def run(self) -> None:
        """运行到循环结束。"""

    def request_stop(self) -> None:
        """通知循环退出。"""


type Action = Callable[[], Awaitable[None]]
type Spawn = Callable[[Coroutine[None, None, None], str], asyncio.Task[None]]


class SessionRuntime[L: Loop]:
    """按会话持有循环和任务，只有注册时的任务能移除自己的资源。"""

    def __init__(self, spawn: Spawn) -> None:
        """复用宿主的任务跟踪和异常报告。"""
        self._spawn = spawn
        self.loops: dict[str, L] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}

    def running(self, sid: str) -> bool:
        """排空超时的任务仍占用执行权。"""
        task = self.tasks.get(sid)
        return task is not None and not task.done()

    async def activate[T](
        self,
        session: SessionControl,
        lock: asyncio.Lock,
        *,
        prepare: Callable[[], Awaitable[T]],
        install: Callable[[T], Awaitable[L]],
        attach: Callable[[L], Awaitable[None]],
        close: Action,
        release: Action,
    ) -> bool:
        """锁外准备；锁内接管、登记、挂靠和回执。停止使旧准备失效。"""
        sid = session.id
        generation = session.generation
        staged = await prepare()
        async with session.control_lock:
            if session.generation != generation or self.running(sid):
                return False
            task = None
            try:
                async with lock:
                    session.generation += 1
                    loop = await install(staged)
                    task = self._spawn(
                        self._run(sid, loop, lock, close, release),
                        f"workflow-controller-session-{sid}",
                    )
                    self.loops[sid] = loop
                    self.tasks[sid] = task
                    await attach(loop)
            except (Exception, asyncio.CancelledError):
                # 全局锁已释放，允许任务的 finally 取锁收尾。
                if task is None:
                    await release()
                else:
                    loop.request_stop()
                    await asyncio.gather(task, return_exceptions=True)
                raise
            return True

    async def _run(
        self, sid: str, loop: L, lock: asyncio.Lock, close: Action, release: Action
    ) -> None:
        """文件上下文先收尾，再按身份解除登记，最后释放绑定资源。"""
        try:
            await loop.run()
        finally:
            try:
                await close()
            finally:
                async with lock:
                    owned = (
                        self.tasks.get(sid) is asyncio.current_task()
                        and self.loops.get(sid) is loop
                    )
                    if owned:
                        del self.loops[sid]
                        del self.tasks[sid]
                if owned:
                    await release()

    async def drain(
        self,
        sid: str,
        timeout: float,
        *,
        pause: Callable[[L], Awaitable[None]] | None = None,
    ) -> bool:
        """仅停止本次捕获的循环，超时不取消底层任务。"""
        loop = self.loops.get(sid)
        if loop is None:
            return True
        task = self.tasks.get(sid)
        try:
            if pause is not None:
                await pause(loop)
        finally:
            loop.request_stop()
        if task is not None and task is not asyncio.current_task() and not task.done():
            try:
                await asyncio.wait_for(asyncio.shield(task), timeout=timeout)
            except TimeoutError:
                logger.warning(
                    "runtime task for session %s did not finish within %ss; "
                    "a subsequent resume may still race with it",
                    sid,
                    timeout,
                )
                return False
        return True

    async def halt(
        self,
        session: SessionControl,
        change: Action,
        drain: Callable[[], Awaitable[bool]],
    ) -> bool:
        """状态变化和排空共用会话锁，不能把新一轮误作残留。"""
        async with session.control_lock:
            session.generation += 1
            try:
                await change()
            finally:
                drained = await drain()
            return drained
