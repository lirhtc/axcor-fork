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
from contextlib import contextmanager
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Coroutine, Iterable, Iterator
    from contextlib import AbstractContextManager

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


def _consume_task_exceptions(tasks: Iterable[asyncio.Task[None]]) -> None:
    """消费已完成 runtime task 的异常，避免事件循环关闭时重复告警。"""
    for task in tasks:
        if not task.cancelled():
            task.exception()


async def _drain_runtime_tasks(
    tasks: Iterable[asyncio.Task[None]],
    timeout: float,
) -> set[asyncio.Task[None]]:
    """有界等待 runtime task 并消费异常，返回仍未结束的 task。"""
    task_set = set(tasks)
    if not task_set:
        return set()
    done, pending = await asyncio.wait(task_set, timeout=timeout)
    _consume_task_exceptions(done)
    return pending


async def reclaim_stranded_runtime_tasks(
    pending: set[asyncio.Task[None]],
    *,
    drain_timeout_s: float,
    cancel_drain_s: float,
) -> None:
    """强制停驱动后的有界回收：仍有 task 卡住则取消并短回收，无法终结时告警放行。"""
    if not pending:
        return
    pending = await _drain_runtime_tasks(pending, drain_timeout_s)
    if not pending:
        return
    logger.warning(
        "%d runtime task(s) remained after %ss drain; cancelling",
        len(pending),
        drain_timeout_s,
    )
    for task in pending:
        task.cancel()
    pending = await _drain_runtime_tasks(pending, cancel_drain_s)
    if pending:
        logger.warning(
            "%d runtime task(s) remained after cancellation and %ss drain; continuing shutdown",
            len(pending),
            cancel_drain_s,
        )


async def finish_rollback(action: Action) -> None:
    """失败路径中，不让再次取消或清理错误替换原异常。"""
    task = asyncio.ensure_future(action())
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
        except Exception:
            break
    if not task.cancelled() and task.exception() is not None:
        logger.error("session rollback failed", exc_info=task.exception())


class SessionRuntime[L: Loop]:
    """按会话持有循环和任务，只有注册时的任务能移除自己的资源。"""

    def __init__(self, spawn: Spawn) -> None:
        """复用宿主的任务跟踪和异常报告。"""
        self._deletions: dict[str, asyncio.Task[object]] = {}
        self._spawn = spawn
        self._closing = False
        self.loops: dict[str, L] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}

    @contextmanager
    def deletion(self, sid: str) -> Iterator[None]:
        """同一宿主按 ID 独占删除，直到池行移除后的通知与事件清理完成。"""
        owner = asyncio.current_task()
        if owner is None or sid in self._deletions:
            raise RuntimeError(f"session {sid} is already being deleted")
        self._deletions[sid] = owner
        try:
            yield
        finally:
            del self._deletions[sid]

    def check_stop(self, sid: str, drained: bool) -> None:
        """仅删除者把停止超时或仍持有任务视为拒删条件。"""
        if self._deletions.get(sid) is asyncio.current_task() and (
            not drained or self.running(sid)
        ):
            raise RuntimeError(f"session {sid} did not drain; deletion aborted")

    def open(self) -> None:
        """宿主再次启动后允许新激活。"""
        self._closing = False

    async def shutdown(self, lock: asyncio.Lock, timeout: float) -> set[asyncio.Task[None]]:
        """停止接入并给循环正常退出的时间，超时项由宿主停驱动后再回收。"""
        async with lock:
            self._closing = True
            tasks = list(self.tasks.values())
            for loop in list(self.loops.values()):
                loop.request_stop()
        pending = await _drain_runtime_tasks(tasks, timeout)
        self.loops.clear()
        self.tasks.clear()
        return pending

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
        validate: Callable[[T], None] | None = None,
        recover: Callable[[T], Awaitable[None]] | None = None,
    ) -> bool:
        """锁外准备；锁内接管、登记、挂靠和回执。停止使旧准备失效。"""
        sid = session.id
        if self._closing or sid in self._deletions or session.discarded:
            return False
        generation = session.generation
        staged = await prepare()
        async with session.control_lock:
            if session.generation != generation or self.running(sid) or session.discarded:
                return False
            task = None
            restore = None
            try:
                async with lock:
                    if (
                        self._closing
                        or sid in self._deletions
                        or session.discarded
                        or self.running(sid)
                    ):
                        return False
                    if validate is not None:
                        validate(staged)
                    restore = session.checkpoint()
                    loop = await install(staged)
                    runner = self._run(sid, loop, lock, close, release)
                    try:
                        task = self._spawn(runner, f"workflow-controller-session-{sid}")
                    except BaseException:
                        runner.close()
                        raise
                    self.loops[sid] = loop
                    self.tasks[sid] = task
                    await attach(loop)
                    session.activated = True
            except (Exception, asyncio.CancelledError):
                # 全局锁已释放，允许任务的 finally 取锁收尾。
                if restore is None:
                    raise
                if task is None:
                    await finish_rollback(release)
                else:
                    loop.request_stop()
                    await finish_rollback(lambda: task)
                restore()
                if recover is not None:
                    await finish_rollback(lambda: recover(staged))
                raise
            finally:
                # 未进入安装阶段的请求不能让并发准备失效。
                if restore is not None:
                    session.generation += 1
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
            if session.discarded:
                return True
            session.generation += 1
            try:
                await change()
            finally:
                drained = await drain()
            return drained


async def delete_session[T](
    session: SessionControl | None,
    *,
    ownership: AbstractContextManager[None],
    stop: Action,
    clean: Callable[[], T],
    remove: Callable[[], object],
    reclaim: Action,
    notify: Callable[[T], Awaitable[None]],
    erase: Callable[[], None],
) -> None:
    """停止后清理产物和池行；删除通知会落库，须在最后清事件之前发送。"""
    with ownership:
        await stop()
        metadata = clean()
        remove()
        if session is not None:
            session.discarded = True
        await reclaim()
        await notify(metadata)
        erase()
