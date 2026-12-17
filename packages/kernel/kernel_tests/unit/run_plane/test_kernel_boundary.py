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

"""Lock down the existing callers before moving event storage and delivery."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

from workflow_controller.api.run_api import RunAPI
from workflow_controller.config.settings import SessionConfig
from workflow_controller.event.event_bus import EventBus, InterceptResult
from workflow_controller.event.type_registry import EventTypeRegistry
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.manager import SessionPool
from workflow_controller.store.event_router import EventStoreRouter

from .test_group_control import FakeFactory, GroupHarness, OneShotDriver


async def test_run_resume_retries_only_unsettled_members(tmp_path):
    """A failed member keeps its pause mark even after the Run has resumed."""
    driver = OneShotDriver()
    h = GroupHarness(tmp_path, FakeFactory("fake@1", driver))
    api = RunAPI(h.coord)
    run_id = await h.start()
    try:
        await h.eventually(lambda: driver.activated)
        sid = driver.activated[0].session_id
        await api.pause(run_id)
        payload = {"answer": "continue"}
        with patch.object(h.so, "resume_session", side_effect=RuntimeError("not ready")) as resume:
            assert (await api.resume(run_id, payload)).status == "running"
            resume.assert_awaited_once_with(sid)
        assert (await h.store.list_run_sessions(run_id))[0].paused_by == "run"
        await h.eventually(lambda: any(c.kind == "resumed" for c in driver.controls))
        assert next(c.payload for c in driver.controls if c.kind == "resumed") == payload

        await api.resume(run_id)
        assert h.so.resumed == [sid]
        assert (await h.store.list_run_sessions(run_id))[0].paused_by is None
    finally:
        await h.coord.shutdown()


@pytest.mark.parametrize("already_written", [True, False])
async def test_affiliation_owns_roster_write_only_when_it_confirms(already_written):
    """The affiliation hook sees the pooled instance and may have committed its row."""
    pool = SessionPool()
    write = AsyncMock()
    pool.set_event_router(SimpleNamespace(store_session=write))
    seen = []

    async def affiliate(session, config, roster):
        """Record identity outside the hook because the pool tolerates hook failures."""
        seen.append(pool.get(session.id))
        return already_written

    pool.set_affiliation_hook(affiliate)
    session = await pool.create(SessionConfig(name="worker"))
    assert len(seen) == 1 and seen[0] is session
    if already_written:
        write.assert_not_awaited()
    else:
        write.assert_awaited_once()
        assert write.await_args.args[0] == session.id


async def test_run_event_is_committed_before_callbacks_and_delivered_once(tmp_path):
    """A separate reader sees the run row before the awaited observer is released."""
    bus = EventBus(EventStoreRouter(tmp_path), EventTypeRegistry())
    reader = EventStoreRouter(tmp_path).default_store
    entered = asyncio.Event()
    release = asyncio.Event()
    timeline = []
    result = InterceptResult(action="block")
    event = Event.create("", 0, EventType.LOG_AUTO, {"key": "value"})
    event.run_id = "run1"
    event.context = "step-1"

    async def intercept(received):
        """Read through the other connection while emit is still in progress."""
        rows = reader.get_run_events_sync("run1")
        timeline.append([(r["context"], r["data"]) for r in rows])
        return result

    async def inline(received):
        """Hold the awaited phase until the test has checked the persisted state."""
        entered.set()
        await release.wait()
        timeline.append("released")

    bus.intercept(event.event_type, intercept)
    bus.observe_awaited(event.event_type, inline)
    delivered = asyncio.Queue()
    bus.observe_all(delivered.put)
    bus.start()
    try:
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            task = tasks.create_task(bus.emit(event))
            await entered.wait()
            assert not task.done() and delivered.empty()
            assert timeline == [[("step-1", {"key": "value"})]]
            release.set()
            assert await task is result
            assert await delivered.get() is event
            assert timeline[-1] == "released"
            # A following event fences the ordinary queue without sleeping.
            marker = Event.create("session-1", 0, EventType.NOTIFICATION)
            await bus.emit_ephemeral(marker)
            assert await delivered.get() is marker
            assert len(reader.get_run_events_sync("run1")) == 1
            assert reader.get_recent_sync(10) == []
    finally:
        await bus.stop()
