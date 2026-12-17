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

"""Synchronous batch writes invoked by the async store on worker threads."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from collections.abc import Sequence
    from datetime import datetime

    from workflow_controller.session.events import Event


class EventWriter(Protocol):
    """Commit a single batch before returning, or roll back the entire batch."""

    def write_session(self, events: Sequence[Event]) -> None:
        """Replay a UUID without moving its existing cursor."""
        ...

    def write_run(
        self,
        run_id: str,
        events: Sequence[tuple[Any, dict[str, Any]]],
        *,
        context: str | None,
        timestamp: datetime | None = None,
    ) -> None:
        """Append ordered run events with one timestamp per batch."""
        ...
