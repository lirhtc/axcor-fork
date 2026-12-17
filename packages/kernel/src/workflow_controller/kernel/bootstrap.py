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

"""Bind kernel interfaces to the default local adapters."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from workflow_controller.kernel.adapters.local_bus.bus import InProcessEventBus
from workflow_controller.kernel.adapters.sqlite.event_writer import SQLiteEventWriter

if TYPE_CHECKING:
    from collections.abc import Callable

    from workflow_controller.kernel.adapters.sqlite.write_connection import SQLiteWriteConnection
    from workflow_controller.kernel.core.event.bus import EventDispatcher, Subscriptions
    from workflow_controller.kernel.core.store.events import EventWriter
    from workflow_controller.session.events import Event


def create_event_writer(writes: SQLiteWriteConnection) -> EventWriter:
    """Create the event writer for one store without opening a second connection."""
    return SQLiteEventWriter(writes)


def create_event_dispatcher(
    observers: Subscriptions[Event],
    awaited: Subscriptions[Event],
    key_for: Callable[[Any], str],
) -> EventDispatcher[Event]:
    """Select delivery for this bus without registering additional handlers."""
    return InProcessEventBus(observers, awaited, key_for)
