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

"""中断恢复、旧库回填和隐式组归属。"""

import sqlite3
from pathlib import Path

import pytest

from workflow_controller.core.resource_groups import ResourceGroupManager
from workflow_controller.core.runs import RunKind, RunNotFoundError, RunStore


async def test_legacy_backfill_preserves_ids_and_unique_members(tmp_path: Path) -> None:
    db = tmp_path / "events.db"
    store = RunStore(db)
    run = await store.create("P", "test", max_parallel=2)
    empty = await store.create("", "", kind=RunKind.CONTAINER)
    implicit = await store.mint_implicit(session_id="solo")
    await store.attach_session(run.run_id, "A")
    store.close()
    # 创建已提交后应答丢失。留一条已回填映射，模拟升级中断。
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM resource_groups").fetchone()[0] == 3
        conn.execute("DELETE FROM resource_groups WHERE run_id != ?", (run.run_id,))

    for _ in range(2):
        reopened = RunStore(db)
        groups = ResourceGroupManager(reopened)
        try:
            identity = await groups.for_run(run.run_id)
            assert identity.group_id == f"rg:{run.run_id}"
            assert identity.max_parallel == 2
            assert await groups.members(run.run_id) == ["A"]
            assert await groups.members(empty.run_id) == []
            assert await groups.members(implicit) == ["solo"]
            assert len(await reopened.list_runs()) == 2
            assert len(await reopened.list_runs(include_implicit=True)) == 3
            with pytest.raises(ValueError):
                await reopened.attach_session(empty.run_id, "A")
        finally:
            reopened.close()
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT COUNT(*) FROM resource_groups").fetchone()[0] == 3
    await store.discard_affiliation("solo")
    with pytest.raises(RunNotFoundError):
        await ResourceGroupManager(store).for_run(implicit)
    store.close()
