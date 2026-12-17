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

"""按资源组管理成员，保留旧 Run 标识作为兼容入口。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from workflow_controller.plugin.run_driver import SessionActivated

if TYPE_CHECKING:
    import asyncio
    import sqlite3
    from collections.abc import Awaitable, Callable

    from workflow_controller.core.control_leases import ControlLeases
    from workflow_controller.core.run_coordinator_helpers import RunRuntime


@dataclass(frozen=True)
class ResourceGroup:
    group_id: str
    run_id: str
    max_parallel: int | None
    stop_requested: bool = False
    closed: bool = False


class StateStore(Protocol):
    async def record_group_control(self, run_id: str, *, stop: bool, closed: bool) -> None: ...
    async def resource_group(self, run_id: str) -> ResourceGroup: ...
    async def group_session_ids(self, group_id: str) -> list[str]: ...


class ActivationReceipt:
    """每次派发独占一份回执，取消和正常完成争用同一结算机会。"""

    def __init__(
        self, submit: Callable[[SessionActivated], None], identity: str, context: str | None
    ) -> None:
        self._submit = submit
        self._identity = identity
        self._context = context
        self._settled = False

    def settle(self, result: SessionActivated) -> None:
        if not self._settled:
            self._settled = True
            self._submit(result)

    def on_done(self, task: asyncio.Task[None]) -> None:
        if task.cancelled():
            self.settle(SessionActivated(self._identity, self._context, False, "cancelled"))


class ResourceGroupManager:
    def __init__(self, state: StateStore) -> None:
        self._state = state
        self._paused: set[str] = set()
        self.leases: ControlLeases | None = None

    def bind_leases(self, leases: ControlLeases) -> None:
        """Opt in at trusted host assembly, never via the public control API."""
        if self.leases is not None and self.leases is not leases:
            raise RuntimeError("lease service already bound")
        self.leases = leases

    def pause_admission(self, run_id: str) -> None:
        self._paused.add(run_id)

    def open_admission(self, run_id: str) -> None:
        self._paused.discard(run_id)

    def admission_open(self, run_id: str) -> bool:
        return run_id not in self._paused and (
            self.leases is None or self.leases.admission_open(run_id)
        )

    def can_start(
        self, rt: RunRuntime, terminal: Callable[[str], bool], replacing: str | None
    ) -> bool:
        """在同一事件循环同步判定。脚本和还没派发的任务不计入额度。"""
        if not self.admission_open(rt.run_id):
            return False
        if rt.max_parallel is None:
            return True
        active = rt.in_flight - rt.deferred_starts
        active += sum(
            1
            for sid in rt.session_ids
            if sid != replacing and sid not in rt.in_flight_sessions and not terminal(sid)
        )
        return active < rt.max_parallel

    def reserve(
        self, rt: RunRuntime, *, replacing: str | None, context: str | None, queued: bool
    ) -> None:
        if not self.admission_open(rt.run_id):
            raise RuntimeError("资源组已暂停新会话")
        if queued:
            rt.deferred_starts -= 1
        else:
            rt.in_flight += 1
        if replacing:
            rt.in_flight_sessions.add(replacing)
        elif context:
            rt.in_flight_contexts.add(context)

    async def request_stop(self, run_id: str) -> None:
        self.pause_admission(run_id)
        await self._state.record_group_control(run_id, stop=True, closed=False)

    async def close(
        self, run_id: str, drain: Callable[[], Awaitable[bool]], *, persistent: bool = True
    ) -> None:
        self.pause_admission(run_id)
        if not await drain():
            raise RuntimeError(f"run {run_id} 仍有资源未确认退出")
        if persistent:
            await self._state.record_group_control(run_id, stop=False, closed=True)

    async def for_run(self, run_id: str) -> ResourceGroup:
        return await self._state.resource_group(run_id)

    async def members(self, run_id: str) -> list[str]:
        group = await self.for_run(run_id)
        return await self._state.group_session_ids(group.group_id)


def ensure_resource_groups(conn: sqlite3.Connection) -> None:
    """先安装新写入规则，再幂等补齐旧行，任一步退出均可重入。"""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS resource_groups (
            group_id TEXT NOT NULL PRIMARY KEY,
            run_id TEXT NOT NULL UNIQUE REFERENCES runs(run_id) ON DELETE CASCADE
        )
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS create_run_group AFTER INSERT ON runs
        BEGIN
            INSERT INTO resource_groups(group_id, run_id)
            VALUES ('rg:' || NEW.run_id, NEW.run_id);
        END
    """)
    conn.execute("""
        INSERT INTO resource_groups(group_id, run_id)
        SELECT 'rg:' || r.run_id, r.run_id FROM runs r
        WHERE NOT EXISTS(SELECT 1 FROM resource_groups g WHERE g.run_id = r.run_id)
        ON CONFLICT(run_id) DO NOTHING
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS resource_group_control (
            run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,
            stop_requested INTEGER NOT NULL,
            closed INTEGER NOT NULL
        )
    """)
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS reopen_run_group AFTER UPDATE OF reopened_at ON runs
        WHEN NEW.reopened_at IS NOT NULL
        BEGIN
            DELETE FROM resource_group_control WHERE run_id = NEW.run_id;
        END
    """)
