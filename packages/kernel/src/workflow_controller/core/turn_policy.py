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

"""Workflow application policy for the boundary between two driver queries."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.session.session import Session


class TurnAction(Enum):
    """Actions consumed by the application loop after a query."""

    CONTINUE = "continue"
    WAIT = "wait"
    FINISH = "finish"
    FAIL = "fail"


@dataclass(frozen=True)
class TurnDecision:
    """Wait and gate handlers may already have supplied the next prompt."""

    action: TurnAction
    feedback: str | None = None
    handled: bool = False


@dataclass(frozen=True)
class TurnPolicy:
    """Apply app-specific checks lazily so only one handler can consume an input."""

    gate: Callable[[], Awaitable[bool]]
    question: Callable[[], Awaitable[bool]]
    stop_requested: Callable[[], bool]
    retry: Callable[[], Awaitable[bool]]
    manual: Callable[[], Awaitable[bool]]
    reviewer: Callable[[], Awaitable[bool]]
    evaluate: Callable[[], Awaitable[tuple[str | None, bool]]]

    async def next(self, session: Session) -> TurnDecision:
        """Select the next action without starting or cancelling a query."""
        # Forced handoff can still act at a paused boundary.
        gate_handled = await self.gate()
        if session.loop_status != "yes":
            if session.stop_reason in {"error", "gate_failed"}:
                return TurnDecision(TurnAction.FAIL, handled=True)
            return TurnDecision(TurnAction.FINISH, handled=True)
        if gate_handled:
            return TurnDecision(TurnAction.CONTINUE, handled=True)
        if await self.question():
            return TurnDecision(TurnAction.WAIT, handled=True)
        if self.stop_requested():
            return TurnDecision(TurnAction.FINISH)
        if await self.retry() or await self.manual():
            return TurnDecision(TurnAction.WAIT, handled=True)
        if await self.reviewer():
            return TurnDecision(TurnAction.FINISH, handled=True)
        feedback, completed = await self.evaluate()
        if completed:
            return TurnDecision(TurnAction.FINISH, handled=True)
        return TurnDecision(TurnAction.CONTINUE, feedback)
