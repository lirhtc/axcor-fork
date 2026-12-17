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

"""会话归属存取接口与提交后的缓存更新。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence
    from datetime import datetime

    AuditFn = Callable[[str, str], Awaitable[None]]
    NativeBoundFn = Callable[[str, str], None]


class RunInfo(Protocol):
    """恢复归属只需判断 Run 类型。"""

    kind: str


class RunReader(Protocol):
    """按标识查询，缺失时保留存储端的异常。"""

    async def get(self, run_id: str) -> RunInfo:
        """读取指定 Run。"""
        ...


class AffiliationRow(Protocol):
    """重建缓存用的成员字段。"""

    session_id: str
    run_id: str
    role: str
    context: str | None


class AffiliationStore(RunReader, Protocol):
    """归属写入以完整事务为单位。"""

    async def list_run_affiliations(self) -> Sequence[AffiliationRow]:
        """返回全部归属。"""
        ...

    async def attach_session(
        self,
        run_id: str,
        session_id: str,
        *,
        role: str,
        context: str | None,
        native_session_id: str | None,
    ) -> bool:
        """首次关联返回 True，重复关联可更新原生标识，跨 Run 冲突报错。"""
        ...

    async def set_session_context(self, run_id: str, session_id: str, context: str | None) -> None:
        """更新成员标签。"""
        ...

    async def set_session_native_id(self, session_id: str, native_session_id: str) -> None:
        """更新原生会话标识。"""
        ...

    async def mint_implicit(
        self,
        *,
        session_id: str,
        role: str,
        label: str,
        created_at: datetime | None,
        roster: dict | None,
    ) -> str:
        """在同一事务创建 Run、成员和可选的会话行。"""
        ...

    async def discard_affiliation(self, session_id: str, *, delete_roster: bool) -> str | None:
        """在同一事务删除归属、空隐式 Run 和指定的会话行。"""
        ...


@dataclass(frozen=True)
class SessionRunAffiliation:
    """session 的 run 归属（run_sessions 行的内存投影）。"""

    run_id: str
    role: str = "executor"
    context: str | None = None


class AffiliationIndex:
    """归属唯一写点：显式 attach / 隐式 mint + 归属缓存维护。"""

    def __init__(
        self,
        run_store: AffiliationStore,
        *,
        audit: AuditFn | None = None,
        on_native_bound: NativeBoundFn | None = None,
    ) -> None:
        """每个实例持有独立缓存，写入成功后才通知宿主。"""
        self._run_store = run_store
        self._audit = audit
        self._on_native_bound = on_native_bound
        self._cache: dict[str, SessionRunAffiliation] = {}

    def resolve(self, session_id: str) -> SessionRunAffiliation | None:
        """打戳热路径：内存 dict 查找，零 join。"""
        return self._cache.get(session_id)

    async def attach(
        self,
        session_id: str,
        run_id: str,
        *,
        role: str = "executor",
        context: str | None = None,
        native_session_id: str | None = None,
    ) -> bool:
        """先绑定原生标识，再更新缓存，仅首次关联发送审计。"""
        inserted = await self._run_store.attach_session(
            run_id,
            session_id,
            role=role,
            context=context,
            native_session_id=native_session_id,
        )
        if native_session_id is not None and self._on_native_bound is not None:
            # 幂等重挂同样同步：列写短路不代表映射已与列一致（可能仍持旧值）
            self._on_native_bound(native_session_id, session_id)
        if inserted:
            self._cache[session_id] = SessionRunAffiliation(
                run_id=run_id, role=role, context=context
            )
            if self._audit is not None:
                await self._audit(session_id, run_id)
        elif context is not None and session_id in self._cache:
            cached = self._cache[session_id]
            if cached.context != context:
                # 激活后分派方可能补传 context。这里只更新打戳用的缓存，
                # 持久值仍由 set_session_context 单独写入。
                self._cache[session_id] = SessionRunAffiliation(
                    run_id=cached.run_id, role=cached.role, context=context
                )
        return inserted

    async def set_context(self, session_id: str, context: str | None) -> None:
        """更新记录和缓存中的成员标签，无归属则跳过。"""
        aff = self._cache.get(session_id)
        if aff is None:
            return
        await self._run_store.set_session_context(aff.run_id, session_id, context)
        self._cache[session_id] = SessionRunAffiliation(
            run_id=aff.run_id, role=aff.role, context=context
        )

    async def set_native_session_id(self, session_id: str, native_session_id: str) -> None:
        """更新原生会话标识，无归属则跳过。"""
        if session_id not in self._cache:
            return
        await self._run_store.set_session_native_id(session_id, native_session_id)

    async def mint_for(
        self,
        session_id: str,
        *,
        role: str,
        label: str,
        created_at: datetime | None = None,
        roster: dict | None = None,
    ) -> str:
        """创建隐式归属，供会话创建与启动恢复共用。"""
        run_id = await self._run_store.mint_implicit(
            session_id=session_id,
            role=role,
            label=label,
            created_at=created_at,
            roster=roster,
        )
        self._cache[session_id] = SessionRunAffiliation(run_id=run_id, role=role)
        return run_id

    async def discard(
        self,
        session_id: str,
        *,
        delete_roster: bool = False,
    ) -> str | None:
        """删除事务提交后再驱逐缓存。"""
        run_id = await self._run_store.discard_affiliation(
            session_id,
            delete_roster=delete_roster,
        )
        self._cache.pop(session_id, None)
        return run_id

    def evict(self, session_id: str) -> None:
        """仅驱逐缓存（归属行保留的删除路径，如显式 run 成员）。"""
        self._cache.pop(session_id, None)

    async def rebuild(self) -> None:
        """缓存重建：run_sessions 为权威；config_json 旁证由补铸消费。"""
        rows = await self._run_store.list_run_affiliations()
        self._cache = {
            row.session_id: SessionRunAffiliation(
                run_id=row.run_id,
                role=row.role,
                context=row.context,
            )
            for row in rows
        }
