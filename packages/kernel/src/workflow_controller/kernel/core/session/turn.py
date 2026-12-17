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

"""单轮执行与等待。由调用方选择何时开始下一轮。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from enum import Enum, auto
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator
    from typing import Any


@asynccontextmanager
async def closing_stream[T](stream: AsyncIterator[T]) -> AsyncIterator[AsyncIterator[T]]:
    """提前停止消费时同步关闭生成器，不依赖事件循环的延迟回收。"""
    try:
        yield stream
    finally:
        if isinstance(stream, AsyncGenerator):
            await stream.aclose()


class Meter(Protocol):
    """只对执行段计时。"""

    def start_active(self) -> None:
        """开始计时。"""

    def settle_active(self) -> None:
        """结算计时。"""

    def set_resume_reprompt(self, flag: bool) -> None:
        """首轮中断且未收到事件时，恢复须重发提示。"""


@dataclass(frozen=True)
class TurnResult:
    """正常返回本轮读到的事件数和中断标记；异常和取消原样传播。"""

    count: int
    interrupted: bool = False


class Wake(Enum):
    """多个信号同时到达时，停止优先，其次是中断。"""

    STOP = auto()
    INTERRUPT = auto()
    READY = auto()


class Turn:
    """一条循环同一时刻只能拥有一轮，执行和等待都可中断。"""

    def __init__(self) -> None:
        """不另起查询任务，使取消直接到达执行器。"""
        self._owner: asyncio.Task[Any] | None = None
        self._started = False

    @contextmanager
    def claim(self) -> Iterator[None]:
        """从检查迭代号前到策略选定下一步，全程拒绝重入。"""
        if self._owner is not None:
            raise RuntimeError("turn already running")
        self._owner = asyncio.current_task()
        self._started = False
        try:
            yield
        finally:
            self._owner = None

    def cancel(self) -> asyncio.Task[Any] | None:
        """只取消当前一轮，保留第一次取消原因。"""
        task = self._owner
        if task is not None and not task.cancelling():
            task.cancel()
        return task

    async def execute[T](
        self,
        meter: Meter,
        iteration: int,
        query: Callable[[], AsyncIterator[T]],
        emit: Callable[[T], Awaitable[object]],
        *,
        interrupt: asyncio.Event,
        accept: Callable[[], bool],
    ) -> TurnResult:
        """执行一次。消费端提前退出也要同步关闭异步生成器。"""
        if self._owner is not asyncio.current_task() or self._started:
            raise RuntimeError("turn requires a fresh claim")
        self._started = True
        count = 0
        cancelled = False
        meter.start_active()
        try:
            async with closing_stream(query()) as stream:
                async for event in stream:
                    count += 1
                    if interrupt.is_set():
                        return TurnResult(count, interrupted=True)
                    if not accept():
                        break
                    await emit(event)
            return TurnResult(count)
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            meter.settle_active()
            meter.set_resume_reprompt(cancelled and iteration == 1 and count == 0)

    async def wait(
        self,
        stop: asyncio.Event,
        interrupt: asyncio.Event,
        *sources: Callable[[], Coroutine[Any, Any, Any]],
        notify: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[Wake, Any]:
        """等待输入或控制信号，通知失败、取消和正常返回均回收所有等待者。"""
        if self._owner is not asyncio.current_task():
            raise RuntimeError("waiting outside the current turn")
        tasks = []
        try:
            for source in sources:
                tasks.append(asyncio.create_task(source()))
            if notify is not None:
                await notify()
            stopped = asyncio.create_task(stop.wait())
            interrupted = asyncio.create_task(interrupt.wait())
            tasks.extend((stopped, interrupted))
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if stopped in done:
                return Wake.STOP, None
            if interrupted in done:
                return Wake.INTERRUPT, None
            return Wake.READY, next(task.result() for task in tasks if task in done)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
