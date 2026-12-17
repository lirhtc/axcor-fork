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

"""SQLite implementation of the kernel event write contract."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Sequence

    from workflow_controller.kernel.adapters.sqlite.write_connection import SQLiteWriteConnection
    from workflow_controller.session.events import Event


def _type_name(event_type: Any) -> str:
    """Accept both registered enum members and plugin-defined names."""
    return event_type if isinstance(event_type, str) else str(event_type.value)


class SQLiteEventWriter:
    """Persist session and run batches using the host store's existing database."""

    def __init__(self, writes: SQLiteWriteConnection) -> None:
        """Share the serialized writer with roster and other non-event writes."""
        self._writes = writes

    def write_session(self, events: Sequence[Event]) -> None:
        """Keep the integer cursor stable when a client retries the same UUID."""
        with self._writes.transaction() as conn:
            for event in events:
                conn.execute(
                    "INSERT INTO events (uuid, run_id, context, session_id, iteration,"
                    " timestamp, event_type, data) VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
                    " ON CONFLICT(uuid) DO UPDATE SET run_id=excluded.run_id,"
                    " context=excluded.context, session_id=excluded.session_id,"
                    " iteration=excluded.iteration, timestamp=excluded.timestamp,"
                    " event_type=excluded.event_type, data=excluded.data",
                    (
                        event.id,
                        event.run_id,
                        event.context,
                        event.session_id,
                        event.iteration,
                        event.timestamp.isoformat(),
                        _type_name(event.event_type),
                        json.dumps(event.data, default=str),
                    ),
                )

    def write_run(
        self,
        run_id: str,
        events: Sequence[tuple[Any, dict[str, Any]]],
        *,
        context: str | None,
        timestamp: datetime | None = None,
    ) -> None:
        """Sample the clock inside the write lock for the whole batch."""
        with self._writes.transaction() as conn:
            stamp = (timestamp or datetime.now(tz=UTC)).isoformat()
            conn.executemany(
                "INSERT INTO run_events (run_id, context, timestamp, event_type, data)"
                " VALUES (?, ?, ?, ?, ?)",
                [
                    (run_id, context, stamp, _type_name(kind), json.dumps(data, default=str))
                    for kind, data in events
                ],
            )
