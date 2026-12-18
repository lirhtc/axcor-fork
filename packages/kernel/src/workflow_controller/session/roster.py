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

"""按操作绑定宿主的会话记录，不公开底层池。"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Iterator

    from workflow_controller.session.session import Session


@dataclass(frozen=True)
class SessionLookup:
    """流水线和会话状态读取，不触发持久化恢复。"""

    get: Callable[[str], Session | None]
    list_sessions: Callable[[], list[Session]]

    @classmethod
    def bind(cls, host: Any) -> SessionLookup:
        """直接构造时允许宿主稍后初始化。"""
        return cls(lambda sid: host.pool.get(sid), lambda: host.pool.list_sessions())


@dataclass(frozen=True)
class ProviderBindings:
    """配置变更只需枚举和保存受影响的会话。"""

    list_sessions: Callable[[], list[Session]]
    persist: Callable[[Session], Awaitable[bool]]

    @classmethod
    def bind(cls, host: Any) -> ProviderBindings:
        """从当前宿主绑定提供商清理所需操作。"""
        return cls(
            SessionLookup.bind(host).list_sessions, lambda session: host.pool.persist(session)
        )


class SessionRoster:
    """详情读、导入、交接与删除时的会话状态转换。"""

    def __init__(self, host: Any) -> None:
        self.lookup = SessionLookup.bind(host)
        self._restore = lambda sid: host.pool.restore_from_store(sid)
        self._discard = lambda sid: host.pool.discard(sid)
        self.remove = lambda sid: host.pool.remove(sid)
        self._create = lambda config: host.pool.create(config)
        self._stop = lambda sid: host.pool.stop(sid)
        self._persist = lambda session: host.pool.persist(session)

    @contextmanager
    def detail(self, sid: str) -> Iterator[Session | None]:
        """历史详情临时恢复，读完后只清理本次恢复的对象。"""
        current = self.lookup.get(sid)
        if current is not None:
            yield current
            return
        restored = self._restore(sid)
        try:
            yield restored
        finally:
            if restored is not None and self.lookup.get(sid) is restored:
                self._discard(sid)

    async def import_session(self, config: Any, native_id: str) -> str:
        """导入终态不启动循环。"""
        session = await self._create(config)
        session.native_session_id = native_id
        session.loop_status = "no"
        session.stop_reason = "imported"
        return session.id

    async def cancel_handoff(self, session: Session) -> None:
        """脱离循环后停止并保存改判，调用方随后补发结局。"""
        await self._stop(session.id)
        session.result = "fail"
        session.loop_status = "no"
        session.stop_reason = "user_cancel"
        await self._persist(session)


@dataclass(frozen=True)
class PluginSessions:
    """插件专用的会话委托，不作为普通应用写入入口。"""

    lookup: SessionLookup
    create: Callable[..., Awaitable[Session]]
    persist: Callable[[Session], Awaitable[bool]]

    @classmethod
    def bind(cls, host: Any) -> PluginSessions:
        """保留插件原语，不经过普通直写守卫或 Run 成员通知。"""
        return cls(
            SessionLookup.bind(host),
            lambda config, **kwargs: host.pool.create(config, **kwargs),
            lambda session: host.pool.persist(session),
        )
