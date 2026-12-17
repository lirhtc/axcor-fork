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

"""事件追加和投递顺序。订阅、拦截策略与消费者生命周期由宿主维护。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable


class EventKey(Protocol):
    """区分纯 Run 事件和会话事件所需的字段。"""

    run_id: str | None
    session_id: str


class EventAppender[T](Protocol):
    """只追加事件，保留数据库的错误语义。"""

    async def store(self, event: T) -> None:
        """写入会话事件，允许存储端补充归属。"""
        ...

    async def store_run_event(self, event: T) -> None:
        """写入无会话标识的 Run 事件。"""
        ...


@dataclass(frozen=True)
class EventDelivery[T: EventKey, Decision]:
    """一次投递只经过一条决策链，等待必要的观察者后再排队。"""

    appender: EventAppender[T]
    decide: Callable[[T], Awaitable[Decision | None]]
    observe_awaited: Callable[[T], Awaitable[None]]
    enqueue: Callable[[T], Awaitable[None]]

    async def emit(self, event: T) -> Decision | None:
        """追加失败或取消时不进入投递流程。"""
        if event.run_id is not None and not event.session_id:
            await self.appender.store_run_event(event)
        else:
            await self.appender.store(event)
        return await self.dispatch(event)

    async def dispatch(self, event: T) -> Decision | None:
        """持久事件与临时事件共用此顺序，不等待后台消费者。"""
        result = await self.decide(event)
        await self.observe_awaited(event)
        await self.enqueue(event)
        return result
