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

"""Run exactly one agent query without any workflow or scheduling dependency."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import TYPE_CHECKING

from workflow_controller.session.events import EventType
from workflow_controller.session.session import SessionState

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.session.events import Event
    from workflow_controller.session.session import Session


class AgentTurnRunner:
    """Deliver the events of one turn and settle its active time on every exit."""

    async def run_once(
        self, session: Session, prompt: str, emit: Callable[[Event], Awaitable[None]]
    ) -> int:
        """Use the current conversation directly, without an orchestrator or a run."""
        if session.query_busy:
            raise RuntimeError("session query already active")
        if session.pause_requested or session.stop_requested or session.loop_status != "yes":
            raise RuntimeError("session cannot accept a turn")

        async def forward(event: Event) -> None:
            """Remember the native identifier in the absence of a pool registration hook."""
            if event.event_type == EventType.ITERATION_START and not session.native_session_id:
                session.native_session_id = event.data.get("session_id") or None
            await emit(event)

        session.current_iteration += 1
        try:
            count = await self.run(session, session.current_iteration, prompt, forward)
            return count or 0
        finally:
            if session.state == SessionState.RUNNING:
                session.state = SessionState.IDLE

    async def run(
        self,
        session: Session,
        iteration: int,
        prompt: str,
        emit: Callable[[Event], Awaitable[None]],
        *,
        redirect: Callable[[], Awaitable[bool]] | None = None,
    ) -> int | None:
        """Forward each event synchronously with its consumer, or return None on redirect."""
        session.start_active()
        event_count = 0
        cancelled = False
        try:
            async with aclosing(session.query(prompt, iteration=iteration)) as stream:
                async for event in stream:
                    event_count += 1
                    if redirect is not None and await redirect():
                        return None
                    if session.loop_status != "yes" and session.stop_reason not in {
                        "error",
                        "gate_failed",
                    }:
                        break
                    await emit(event)
        except asyncio.CancelledError:
            cancelled = True
            raise
        finally:
            session.settle_active()
            # A cancelled first spawn may have lost the initial prompt before persistence.
            session.set_resume_reprompt(cancelled and iteration == 1 and event_count == 0)
        return event_count
