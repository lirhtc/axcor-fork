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

"""Observable ordering and cancellation rules for the existing event API."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from workflow_controller.event.event_bus import EventBus, InterceptResult
from workflow_controller.event.type_registry import EventTypeRegistry
from workflow_controller.kernel import bootstrap
from workflow_controller.session.events import Event, EventType


async def test_prestart_queue_uses_current_observers_and_runs_awaited_inline():
    """An unloaded observer must not receive an event still waiting in the queue."""
    store = AsyncMock()
    bus = EventBus(store, EventTypeRegistry())
    kind = EventType.NOTIFICATION
    event = Event.create("s", 1, kind)
    old = AsyncMock()
    inline = AsyncMock()
    bus.observe(kind, old)
    bus.observe_awaited(kind, inline)
    await bus.emit_ephemeral(event)
    inline.assert_awaited_once_with(event)
    store.store.assert_not_awaited()
    old.assert_not_awaited()

    bus.detach_observer(kind, old)
    seen = asyncio.Queue()

    async def typed(received):
        """Identify the typed subscription at dequeue time."""
        seen.put_nowait(("typed", received))

    async def wildcard(received):
        """Identify the wildcard subscription at dequeue time."""
        seen.put_nowait(("wildcard", received))

    bus.observe(kind, typed)
    bus.observe_all(wildcard)
    bus.start()
    try:
        async with asyncio.timeout(5):
            assert await seen.get() == ("typed", event)
            assert await seen.get() == ("wildcard", event)
        old.assert_not_awaited()
    finally:
        await bus.stop()


async def test_failed_store_does_not_reach_interceptors_or_observers():
    """Only the retry may enter the callback pipeline."""
    store = AsyncMock()
    store.store.side_effect = [OSError("write failed"), None]
    bus = EventBus(store, EventTypeRegistry())
    kind = EventType.NOTIFICATION
    event = Event.create("s", 1, kind)
    verdict = InterceptResult("block")
    high = AsyncMock(return_value=verdict)
    low = AsyncMock(return_value=None)
    bus.intercept(kind, low)
    bus.intercept(kind, high, priority=5)
    awaited = AsyncMock()
    bus.observe_awaited(kind, awaited)
    delivered = asyncio.Queue()
    bus.observe(kind, delivered.put)
    bus.start()
    try:
        with pytest.raises(OSError, match="write failed"):
            await bus.emit(event)
        assert await bus.emit(event) is verdict
        high.assert_awaited_once_with(event)
        low.assert_not_awaited()
        awaited.assert_awaited_once_with(event)
        async with asyncio.timeout(5):
            assert await delivered.get() is event
        assert delivered.empty()
    finally:
        await bus.stop()


async def test_cancelled_awaited_observer_does_not_enqueue_event():
    """A subsequent marker fences the queue after cancellation, without sleeps."""
    store = AsyncMock()
    bus = EventBus(store, EventTypeRegistry())
    kind = EventType.NOTIFICATION
    bus.observe_awaited(kind, AsyncMock(side_effect=asyncio.CancelledError()))
    delivered = asyncio.Queue()
    bus.observe_all(delivered.put)
    with pytest.raises(asyncio.CancelledError):
        await bus.emit(Event.create("s", 1, kind))
    store.store.assert_awaited_once()
    marker = Event.create("s", 2, EventType.LOG_AUTO)
    await bus.emit_ephemeral(marker)
    bus.start()
    try:
        async with asyncio.timeout(5):
            assert await delivered.get() is marker
    finally:
        await bus.stop()


async def test_replacing_delivery_preserves_routing_and_interception(monkeypatch):
    """The adapter sees stamped events but never owns persistence or control decisions."""
    trace = []
    result = InterceptResult("block")
    kind = EventType.NOTIFICATION

    async def save(event):
        """Simulate the router adding the existing run identity."""
        trace.append("stored")
        event.run_id = "r"

    async def intercept(event):
        """A transport replacement cannot bypass or duplicate this decision."""
        trace.append(("intercepted", event.run_id))
        return result

    class Delivery:
        """Minimal replacement with no queue and no background task."""

        processor = None

        def start(self):
            """Track synchronous activation."""
            trace.append("start")

        async def dispatch(self, event):
            """Record delivery rather than invoking any transport."""
            trace.append(("dispatched", event.run_id))

        async def stop(self):
            """Track asynchronous shutdown."""
            trace.append("stop")

    monkeypatch.setattr(bootstrap, "create_event_dispatcher", lambda *_: Delivery())
    store = AsyncMock()
    store.store.side_effect = save
    bus = EventBus(store, EventTypeRegistry())
    bus.intercept(kind, intercept)
    bus.start()
    try:
        assert await bus.emit(Event.create("s", 1, kind)) is result
        assert await bus.emit_ephemeral(Event.create("s", 2, kind)) is None
    finally:
        await bus.stop()
    assert trace == [
        "start",
        "stored",
        ("intercepted", "r"),
        ("dispatched", "r"),
        ("intercepted", None),
        ("dispatched", None),
        "stop",
    ]
