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

"""旧 ID 查询、换代、跨重启删除与可选表清理。"""

from __future__ import annotations

import shutil
import sqlite3
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from workflow_controller.core.kernel_recovery import KernelRecovery
from workflow_controller.core.run_facade import RunFacade
from workflow_controller.core.runs import RunKind, RunStatus, RunStore

from .test_run_deletion import Harness

if TYPE_CHECKING:
    from pathlib import Path


def _seed_optional(db: Path, run_ids: tuple[str, ...]) -> None:
    with sqlite3.connect(db) as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS workflow_decisions(
                run_id TEXT PRIMARY KEY,path TEXT NOT NULL,consumed INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS workflow_pending(run_id TEXT,key TEXT PRIMARY KEY,payload TEXT);
            CREATE TABLE IF NOT EXISTS kernel_commands(
                key TEXT PRIMARY KEY,owner TEXT,digest TEXT,resource TEXT,state TEXT,result TEXT);
        """)
        for rid in run_ids:
            conn.execute("INSERT INTO workflow_decisions VALUES (?, 'application', 3)", (rid,))
            conn.execute("INSERT INTO workflow_pending VALUES (?, ?, '{}')", (rid, rid))
            conn.execute(
                "INSERT INTO kernel_commands VALUES (?, ?, 'd','r','done','{}')", (rid, rid)
            )


async def test_restart_rotates_group_only_and_keeps_other_runs(tmp_path: Path) -> None:
    db = tmp_path / "events.db"
    store = RunStore(db)
    failed = await store.create("program", "fake@1")
    old = await store.resource_group(failed.run_id)
    await store.attach_session(failed.run_id, "S")
    await store.save_driver_state(failed.run_id, {"passed": {"attempts": 1}})
    await store.finish(failed.run_id, RunStatus.FAILED)
    paused = await store.create("program", "fake@1", status=RunStatus.PAUSED)
    done = await store.create("", "", kind=RunKind.CONTAINER)
    await store.finish(done.run_id, RunStatus.COMPLETED)
    _seed_optional(db, (failed.run_id, paused.run_id))
    store.close()
    reopened = RunStore(db)
    facade = RunFacade(reopened)
    try:
        with pytest.raises(ValueError):
            await facade.reopen(paused.run_id)
        current = await facade.reopen(failed.run_id)
        assert current.run_id == failed.run_id and current.reopened_at is not None
        assert (await reopened.resource_group(current.run_id)).group_id != old.group_id
        assert await reopened.group_session_ids(old.group_id) == []
        assert await reopened.list_session_ids(current.run_id) == ["S"]
        assert await reopened.load_driver_state(current.run_id) == {"passed": {"attempts": 1}}
        assert (await facade.get(done.run_id)).status == RunStatus.COMPLETED
        assert (await reopened.create("program", "fake@1")).run_id != current.run_id
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT group_id FROM resource_group_history").fetchall() == [
                (old.group_id,)
            ]
            assert conn.execute("SELECT owner FROM kernel_commands").fetchall() == [
                (paused.run_id,)
            ]
            assert conn.execute("SELECT run_id FROM workflow_pending").fetchall() == [
                (paused.run_id,)
            ]
            assert conn.execute(
                "SELECT path,consumed FROM workflow_decisions WHERE run_id=?", (current.run_id,)
            ).fetchone() == ("application", 0)
    finally:
        reopened.close()


async def test_cleanup_replays_on_boot_after_database_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    h = Harness(tmp_path)
    rid = await h.create_container()
    other = await h.create_container()
    _seed_optional(h.store.db_path, (rid, other))
    root = h.coord.run_data_root(rid)
    root.mkdir(parents=True)
    with monkeypatch.context() as patch:
        patch.setattr(shutil, "rmtree", lambda *a, **kw: None)
        await h.coord.delete_run(rid)
    assert root.exists() and await h.store.pending_deletions() == [rid]
    h.store.close()
    fresh = Harness(tmp_path)
    await fresh.coord.recover_at_boot()
    assert not root.exists() and not await fresh.store.pending_deletions()
    await fresh.coord.delete_run(rid)
    for table, field in (
        ("workflow_pending", "run_id"),
        ("workflow_decisions", "run_id"),
        ("kernel_commands", "owner"),
        ("resource_groups", "run_id"),
    ):
        assert fresh.count(table, f"{field} = ?", (rid,)) == 0
        assert fresh.count(table, f"{field} = ?", (other,)) == 1


async def test_old_run_only_project_has_no_optional_tables(tmp_path: Path) -> None:
    store = RunStore(tmp_path / "run-only.db")
    run = await store.create("program", "fake@1")
    await store.finish(run.run_id, RunStatus.COMPLETED)
    await store.reopen(run.run_id)
    assert await store.delete_run(run.run_id) == []
    assert await store.delete_run(run.run_id) is None
    store.close()


async def test_reopening_disables_previous_lease(tmp_path: Path) -> None:
    store = RunStore(tmp_path / "lease.db")
    run = await store.create("program", "fake@1")
    await store.finish(run.run_id, RunStatus.COMPLETED)
    with sqlite3.connect(store.db_path) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS kernel_leases (
                run_id TEXT PRIMARY KEY REFERENCES resource_groups(run_id) ON DELETE CASCADE,
                controller TEXT NOT NULL, epoch INTEGER NOT NULL, digest TEXT NOT NULL,
                deadline REAL NOT NULL, ready INTEGER NOT NULL)
        """)
        conn.execute("INSERT INTO kernel_leases VALUES(?, 'C1', 7, 'test', 1000, 1)", (run.run_id,))
        conn.execute("""
            CREATE TABLE IF NOT EXISTS kernel_effects(
                effect_id TEXT PRIMARY KEY, run_id TEXT NOT NULL
                REFERENCES kernel_leases(run_id) ON DELETE CASCADE,
                epoch INTEGER NOT NULL, kind TEXT NOT NULL)
        """)
        conn.execute("INSERT INTO kernel_effects VALUES('id', ?, 7, 'start')", (run.run_id,))
    first_group = await store.resource_group(run.run_id)
    with pytest.raises(ValueError, match="尚未完成"):
        await store.reopen(run.run_id)
    assert (await store.get(run.run_id)).status == RunStatus.COMPLETED
    assert await store.resource_group(run.run_id) == first_group
    with sqlite3.connect(store.db_path) as conn:
        conn.execute("DELETE FROM kernel_effects WHERE run_id=?", (run.run_id,))
    await store.reopen(run.run_id)
    with sqlite3.connect(store.db_path) as conn:
        assert conn.execute("SELECT epoch,digest,ready FROM kernel_leases").fetchone() == (7, "", 0)
    store.close()


async def test_pending_delete_does_not_rebuild_workspace(tmp_path: Path) -> None:
    store = RunStore(tmp_path / "events.db")
    run = await store.create("program", "fake@1", work_dir=str(tmp_path))
    await store.mark_deletion(run.run_id, pending=True)
    other_host = RunStore(store.db_path)
    try:
        assert (await other_host.resource_group(run.run_id)).stop_requested
    finally:
        other_host.close()
    recovery = KernelRecovery(store)
    restore = AsyncMock()
    await recovery.restore(restore)
    restore.assert_not_called()
    assert recovery.observations[run.run_id].blocked == "pending deletion"
    store.close()
