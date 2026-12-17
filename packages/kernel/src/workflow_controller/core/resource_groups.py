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

if TYPE_CHECKING:
    import sqlite3


@dataclass(frozen=True)
class ResourceGroup:
    group_id: str
    run_id: str
    max_parallel: int | None


class StateStore(Protocol):
    async def resource_group(self, run_id: str) -> ResourceGroup: ...
    async def group_session_ids(self, group_id: str) -> list[str]: ...


class ResourceGroupManager:
    def __init__(self, state: StateStore) -> None:
        self._state = state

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
