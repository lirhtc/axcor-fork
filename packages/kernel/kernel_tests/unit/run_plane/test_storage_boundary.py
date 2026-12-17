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


"""归属、事件和 Run 读取在存储边界上的共同约定。"""

from __future__ import annotations

import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from workflow_controller.core.runs import (
    RunKind,
    RunNotFoundError,
    RunRecord,
    RunStore,
    SessionRunAffiliationRecord,
)
from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService
from workflow_controller.event.event_bus import EventBus
from workflow_controller.event.type_registry import EventTypeRegistry
from workflow_controller.session.events import Event
from workflow_controller.store.event_router import EventStoreRouter


class MemoryRuns:
    """只实现归属服务需要的读写，不启动宿主或 SQLite。"""

    def __init__(self):
        self.runs = {}
        self.members = {}
        self.rosters = {}

    async def get(self, run_id):
        """缺失的 Run 保留原异常类型。"""
        if run_id not in self.runs:
            raise RunNotFoundError(run_id)
        return self.runs[run_id]

    async def list_run_affiliations(self):
        """读取当前全部归属。"""
        return list(self.members.values())

    async def attach_session(self, run_id, session_id, *, role, context, native_session_id):
        """同一成员只能属于一个 Run。"""
        await self.get(run_id)
        member = self.members.get(session_id)
        if member and member.run_id != run_id:
            raise ValueError(session_id)
        if not member:
            self.members[session_id] = SessionRunAffiliationRecord(
                session_id, run_id, role, context
            )
        if native_session_id is not None:
            await self.set_session_native_id(session_id, native_session_id)
        return member is None

    async def set_session_context(self, run_id, session_id, context):
        """更新指定成员。"""
        member = self.members[session_id]
        assert member.run_id == run_id
        member.context = context

    async def set_session_native_id(self, session_id, native_session_id):
        """移动原生标识。"""
        for member in self.members.values():
            if member.native_session_id == native_session_id:
                member.native_session_id = None
        self.members[session_id].native_session_id = native_session_id

    async def mint_implicit(self, *, session_id, role, label, created_at, roster):
        """创建隐式归属。"""
        if session_id in self.members:
            raise sqlite3.IntegrityError(session_id)
        run_id = f"implicit-{session_id}"
        self.runs[run_id] = RunRecord(run_id, "", "", kind=RunKind.IMPLICIT)
        self.members[session_id] = SessionRunAffiliationRecord(session_id, run_id, role)
        if roster is not None:
            self.rosters[session_id] = roster
        return run_id

    async def discard_affiliation(self, session_id, *, delete_roster):
        """同步移除空隐式 Run。"""
        if delete_roster:
            self.rosters.pop(session_id, None)
        member = self.members.pop(session_id, None)
        if not member:
            return None
        run = self.runs[member.run_id]
        if run.kind == RunKind.IMPLICIT and all(
            row.run_id != run.run_id for row in self.members.values()
        ):
            del self.runs[run.run_id]
        return member.run_id


@pytest.mark.parametrize("sqlite", [False, True])
async def test_affiliation_writes_rebuild_and_conflicts(tmp_path, sqlite):
    """业务结果、缓存和审计时机不随实现改变。"""
    if sqlite:
        store = RunStore(tmp_path / "events.db")
        run = await store.create("example", "test")
    else:
        store = MemoryRuns()
        run = store.runs["r"] = RunRecord("r", "example", "test")
    audit = AsyncMock()
    service = SessionRunAffiliationService(store, audit=audit)
    with pytest.raises(RunNotFoundError):
        await service.attach("s", "missing")
    assert service.resolve("s") is None
    assert await service.attach("s", run.run_id, context="a")
    assert not await service.attach("s", run.run_id, native_session_id="n")
    await service.set_context("s", "b")
    await service.set_native_session_id("s", "new")
    audit.assert_awaited_once_with("s", run.run_id)
    implicit = await service.mint_for("i", role="worker", label="implicit")
    with pytest.raises(ValueError):
        await service.attach("s", implicit)
    assert (await store.get(implicit)).kind == RunKind.IMPLICIT
    restored = SessionRunAffiliationService(store)
    await restored.rebuild()
    assert restored.resolve("s") == service.resolve("s")
    assert restored.resolve("s").context == "b"
    assert restored.resolve("s").run_id == run.run_id
    assert restored.resolve("i").run_id == implicit
    rows = await store.list_run_affiliations()
    assert next(row for row in rows if row.session_id == "s").native_session_id == "new"
    # 重启时按 Run 类型清理孤儿，同时修复冲突的配置。
    session = SimpleNamespace(id="s", config=SimpleNamespace(run_id="obsolete"))
    pool = SimpleNamespace(list_sessions=lambda: [session], persist=AsyncMock())
    await restored.recover_at_boot(pool)
    assert session.config.run_id == run.run_id
    pool.persist.assert_awaited_once_with(session)
    assert restored.resolve("i") is None
    assert await restored.discard("i") is None
    with pytest.raises(RunNotFoundError):
        await store.get(implicit)


async def test_roster_failures_roll_back_all_tables_and_cache(tmp_path):
    """在事务最后一张表注入故障，重开连接后检查前两张表。"""
    path = tmp_path / "events.db"
    store = RunStore(path)
    service = SessionRunAffiliationService(store)
    await service.rebuild()
    now = datetime.now(UTC).isoformat()
    roster = dict(id="s", name="s", config_json="{}", created_at=now, last_activity=now)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute(
            "CREATE TRIGGER fail BEFORE INSERT ON sessions BEGIN SELECT RAISE(ABORT, 'insert'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="insert"):
            await service.mint_for("s", role="worker", label="s", roster=roster.copy())
        assert service.resolve("s") is None
        assert await store.list_runs(include_implicit=True) == []
        assert await store.list_run_affiliations() == []
        conn.execute("DROP TRIGGER fail")
        run_id = await service.mint_for("s", role="worker", label="s", roster=roster)
        conn.execute(
            "CREATE TRIGGER fail BEFORE DELETE ON sessions BEGIN SELECT RAISE(ABORT, 'delete'); END"
        )
        with pytest.raises(sqlite3.IntegrityError, match="delete"):
            await service.discard("s", delete_roster=True)
        assert service.resolve("s").run_id == run_id
        conn.execute("DROP TRIGGER fail")
        store.close()
        reopened = RunStore(path)
        restored = SessionRunAffiliationService(reopened)
        await restored.rebuild()
        assert restored.resolve("s") == service.resolve("s")
        assert (await reopened.get(run_id)).kind == RunKind.IMPLICIT
        assert conn.execute("SELECT id FROM sessions").fetchall() == [("s",)]
        await restored.discard("s", delete_roster=True)
        assert conn.execute("SELECT id FROM sessions").fetchall() == []


async def test_failed_append_does_not_dispatch_or_advance_cursors(tmp_path):
    """真实单库重启后仍能按旧游标读取，驱动状态与会话归属保留。"""
    router = EventStoreRouter(tmp_path)
    store = RunStore(router.db_path)
    run = await store.create("example", "test")
    await store.save_driver_state(run.run_id, {"step": 2})
    service = SessionRunAffiliationService(store)
    await service.attach("s", run.run_id, context="node")
    router.set_run_stamper(service.resolve)
    bus = EventBus(router, EventTypeRegistry())
    event = Event.create("s", 1, "item")
    await bus.emit(event)
    cursor = router.snapshot_event_cursor()
    await bus.emit(event)
    assert router.snapshot_event_cursor() == cursor
    run_event = Event.create("", 1, "output")
    run_event.run_id = run.run_id
    await bus.emit(run_event)
    run_cursor = router.snapshot_run_event_cursor()
    decision, observer = AsyncMock(), AsyncMock()
    bus.intercept("fail", decision)
    bus.observe_all_awaited(observer)
    with closing(sqlite3.connect(router.db_path)) as conn:
        for table in ("events", "run_events"):
            conn.execute(
                f"CREATE TRIGGER reject_{table} BEFORE INSERT ON {table} WHEN NEW.event_type='fail' BEGIN SELECT RAISE(ABORT, 'fail'); END"
            )
        failed = Event.create("s", 2, "fail")
        with pytest.raises(sqlite3.IntegrityError):
            await bus.emit(failed)
        failed_run = Event.create("", 2, "fail")
        failed_run.run_id = run.run_id
        with pytest.raises(sqlite3.IntegrityError):
            await bus.emit(failed_run)
        with pytest.raises(sqlite3.IntegrityError):
            await router.store_many([Event.create("s", 2, "item"), failed])
        with pytest.raises(sqlite3.IntegrityError):
            await router.default_store.store_run_events_batch(
                run.run_id, [("ok", {}), ("fail", {})]
            )
    decision.assert_not_awaited()
    observer.assert_not_awaited()
    store.close()
    router = EventStoreRouter(tmp_path)
    reopened = RunStore(router.db_path)
    assert await reopened.load_driver_state(run.run_id) == {"step": 2}
    restored = SessionRunAffiliationService(reopened)
    await restored.rebuild()
    assert restored.resolve("s").context == "node"
    assert router.get_events_since_cursor(cursor) == (cursor, [])
    assert router.get_run_events_since_cursor(run_cursor) == (run_cursor, [])
    assert router.get_events_since_cursor("0") == (cursor, [event])
    assert event.run_id == run.run_id and event.context == "node"
    assert len(router.get_run_events_since_cursor("0")[1]) == 1
