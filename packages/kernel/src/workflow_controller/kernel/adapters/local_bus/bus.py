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

"""Queue ordinary notifications and await the callbacks that must finish inline."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

    from workflow_controller.kernel.core.event.bus import Subscriptions
    from workflow_controller.session.events import Event

logger = logging.getLogger("workflow_controller.event.event_bus")


class InProcessEventBus:
    """One worker and one queue per bus, with subscriptions owned by the caller."""

    def __init__(
        self,
        observers: Subscriptions[Event],
        awaited: Subscriptions[Event],
        key_for: Callable[[Any], str],
    ) -> None:
        """Use live subscription maps so uninstall also affects queued events."""
        self._observers = observers
        self._awaited = awaited
        self._key_for = key_for
        self._queue: asyncio.Queue[Event] = asyncio.Queue()
        self.processor: asyncio.Task[None] | None = None

    def start(self) -> None:
        """Start the background consumer on the active event loop."""
        self.processor = asyncio.create_task(self._consume())

    async def stop(self) -> None:
        """Cancel and await the current worker, including its cleanup."""
        processor, self.processor = self.processor, None
        if processor is not None:
            processor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await processor

    async def dispatch(self, event: Event) -> None:
        """Snapshot inline observers before invoking any of them, then queue the event."""
        key = self._key_for(event.event_type)
        handlers = (*self._awaited.get(key, ()), *self._awaited.get("*", ()))
        for handler in handlers:
            try:
                await handler(event)
            except Exception:
                logger.exception("awaited observer raised for %s", event.event_type)
        await self._queue.put(event)

    async def _consume(self) -> None:
        """Resolve typed and wildcard subscriptions at their original consumption points."""
        while True:
            event = await self._queue.get()
            for handler in self._observers.get(self._key_for(event.event_type), ()):
                try:
                    await handler(event)
                except Exception:
                    logger.exception("observer raised for %s", event.event_type)
            for handler in self._observers.get("*", ()):
                try:
                    await handler(event)
                except Exception:
                    logger.exception("wildcard observer raised")
