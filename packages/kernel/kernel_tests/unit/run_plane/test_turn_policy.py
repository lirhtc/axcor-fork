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

"""Check the policy with no driver, workflow run, evaluator service or task loop."""

import pytest

from workflow_controller.core.turn_policy import TurnAction, TurnPolicy
from workflow_controller.session.session import Session


@pytest.mark.parametrize(
    ("selected", "action", "last_check"),
    [
        ("handoff", TurnAction.CONTINUE, "gate"),
        ("failed", TurnAction.FAIL, "gate"),
        ("retired", TurnAction.FINISH, "gate"),
        ("question", TurnAction.WAIT, "question"),
        ("pause", TurnAction.FINISH, "question"),
        ("retry", TurnAction.WAIT, "retry"),
        ("manual", TurnAction.WAIT, "manual"),
        ("reviewer", TurnAction.FINISH, "reviewer"),
        ("complete", TurnAction.FINISH, "evaluation"),
        ("feedback", TurnAction.CONTINUE, "evaluation"),
    ],
)
async def test_turn_selection_is_ordered(selected, action, last_check):
    """A boundary consumes at most one wait or decision and never issues a query."""
    session = Session()
    seen = []
    if selected in {"failed", "retired"}:
        session.loop_status = "no"
        session.stop_reason = "gate_failed" if selected == "failed" else "user_pause"

    async def check(name):
        """Record any accidental evaluation past the deciding check."""
        seen.append(name)
        return selected == name or (name == "gate" and selected == "handoff")

    async def evaluate():
        """Propagate the evaluator's result only after all prior checks."""
        seen.append("evaluation")
        return "one more", selected == "complete"

    result = await TurnPolicy(
        gate=lambda: check("gate"),
        question=lambda: check("question"),
        stop_requested=lambda: selected == "pause",
        retry=lambda: check("retry"),
        manual=lambda: check("manual"),
        reviewer=lambda: check("reviewer"),
        evaluate=evaluate,
    ).next(session)
    sequence = ["gate", "question", "retry", "manual", "reviewer", "evaluation"]
    assert seen == sequence[: sequence.index(last_check) + 1]
    assert result.action == action
    assert result.handled == (selected not in {"pause", "feedback"})
    assert result.feedback == ("one more" if selected == "feedback" else None)
    assert session.current_iteration == 0
