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

"""Check event writes through the existing store and router entry points."""

from __future__ import annotations

import sqlite3
import threading
from datetime import UTC, datetime

import pytest

from workflow_controller.kernel import bootstrap
from workflow_controller.session.events import Event, EventType
from workflow_controller.store.event_router import EventStoreRouter
from workflow_controller.store.event_store import EventStore


@pytest.mark.parametrize("table", ["events", "run_events"])
async def test_failed_batch_is_invisible_and_next_write_does_not_commit_it(tmp_path, table):
    """Abort the second insert and read from another connection before and after a retry."""
    db = tmp_path / "events.db"
    store = EventStore(db)
    reader = sqlite3.connect(db)
    try:
        reader.execute(f"""
            CREATE TRIGGER fail_second BEFORE INSERT ON {table}
            WHEN NEW.event_type = 'bad'
            BEGIN SELECT RAISE(ABORT, 'injected failure'); END
        """)
        batch = [Event.create("s", 1, kind) for kind in ("first", "bad")]
        with pytest.raises(sqlite3.IntegrityError, match="injected failure"):
            if table == "events":
                await store.store_many(batch)
            else:
                await store.store_run_events_batch("r", [(e.event_type, e.data) for e in batch])
        assert reader.execute(f"SELECT count(*) FROM {table}").fetchone() == (0,)

        if table == "events":
            await store.store(Event.create("s", 2, "retry"))
        else:
            await store.store_run_event("r", "retry", {})
        assert reader.execute(f"SELECT event_type FROM {table}").fetchall() == [("retry",)]
    finally:
        reader.close()


async def test_reopen_reads_each_cursor_without_replaying_updated_session_uuid(tmp_path):
    """Updates retain their primary key and run batches have a separate append-only cursor."""
    router = EventStoreRouter(tmp_path)
    first = Event.create("s", 1, EventType.NOTIFICATION, {"v": 1})
    await router.store(first)
    timestamp = datetime(2025, 1, 1, tzinfo=UTC)
    await router.default_store.store_run_event("r", "start", {}, timestamp=timestamp)
    session_cursor = router.snapshot_event_cursor()
    run_cursor = router.snapshot_run_event_cursor()

    first.data["v"] = 2
    await router.store_many([first, Event.create("s", 2, "custom")])
    await router.default_store.store_run_events_batch(
        "r",
        [("process_output", {"proc_id": "p7"}), ("process_exit", {"proc_id": "p7"})],
        context="node-A",
    )

    other = EventStoreRouter(tmp_path)
    assert other.default_store.get_run_events_sync("r")[0]["timestamp"] == timestamp.isoformat()
    assert other.get_events_sync("s")[0].data == {"v": 2}
    next_session, events = other.get_events_since_cursor(session_cursor)
    assert [e.event_type for e in events] == ["custom"]
    next_run, rows = other.get_run_events_since_cursor(run_cursor)
    assert [r["event_type"] for r in rows] == ["process_output", "process_exit"]
    assert all(r["context"] == "node-A" and r["data"]["proc_id"] == "p7" for r in rows)
    assert rows[0]["timestamp"] == rows[1]["timestamp"]
    assert other.get_run_events_since_cursor(next_run) == (next_run, [])
    assert other.get_events_since_cursor(next_session) == (next_session, [])


async def test_store_uses_injected_writer_on_a_worker_thread(tmp_path, monkeypatch):
    """All four old entry points must reach the selected implementation off the loop."""
    loop_thread = threading.get_ident()
    calls = []

    class RecordingWriter:
        """Stand in for a storage adapter without importing a SQLite implementation."""

        def write_session(self, events):
            """Record session batches as received."""
            assert threading.get_ident() != loop_thread
            calls.append(tuple(events))

        def write_run(self, run_id, events, *, context, timestamp=None):
            """Record run identity, order, and explicit timestamps."""
            assert threading.get_ident() != loop_thread
            calls.append((run_id, tuple(events), context, timestamp))

    monkeypatch.setattr(bootstrap, "create_event_writer", lambda writes: RecordingWriter())
    store = EventStore(tmp_path / "events.db")
    one = Event.create("s", 1, "custom")
    two = Event.create("s", 2, "custom")
    await store.store(one)
    await store.store_many([one, two])
    await store.store_run_event("r", "one", {}, context="node", timestamp=one.timestamp)
    await store.store_run_events_batch("r", [("two", {}), ("three", {})])
    assert calls == [
        (one,),
        (one, two),
        ("r", (("one", {}),), "node", one.timestamp),
        ("r", (("two", {}), ("three", {})), None, None),
    ]
    assert store.get_max_event_id_sync() == store.get_max_run_event_id_sync() == 0
