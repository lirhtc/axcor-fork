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

"""Event delivery after the caller has completed persistence and gate decisions."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    import asyncio

# Live, read-only views. Removing a subscription replaces the entry for its key.
type Subscriptions[T] = Mapping[str, Sequence[Callable[[T], Awaitable[None]]]]


class EventDispatcher[T](Protocol):
    """Deliver the original event to awaited observers and then enqueue it."""

    @property
    def processor(self) -> asyncio.Task[None] | None:
        """Return the current background task if this dispatcher uses one."""
        ...

    def start(self) -> None:
        """Start consuming queued events."""
        ...

    async def stop(self) -> None:
        """Wait for the consumer to finish shutting down."""
        ...

    async def dispatch(self, event: T) -> None:
        """Wait for inline callbacks, without waiting for background observers."""
        ...
