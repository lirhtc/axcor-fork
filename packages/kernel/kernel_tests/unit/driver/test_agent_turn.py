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

"""Direct one-turn assembly without a run, store or external agent."""

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest

from workflow_controller.driver import factory
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session, SessionState
from workflow_controller.session.turn import AgentTurnRunner


@pytest.fixture
def offline(monkeypatch):
    """Block a driver before the first event or release it immediately."""
    started = asyncio.Event()
    release = asyncio.Event()

    async def query(prompt, *, session_id, iteration, **kwargs):
        """Return a native id and exactly one tail event."""
        started.set()
        await release.wait()
        if prompt == "fail":
            raise ValueError("offline failure")
        yield Event.create(
            session_id, iteration, EventType.ITERATION_START, {"session_id": "native"}
        )
        yield Event.create(session_id, iteration, EventType.ITERATION_END, {"reason": "ok"})

    driver = Mock(query=query, stop=AsyncMock(), kill=AsyncMock())
    driver.prepare_model_and_env.return_value = ("", {})
    create = Mock(return_value=driver)
    monkeypatch.setattr(factory, "create_driver", create)
    return create, started, release


async def test_one_turn_continues_only_the_conversation(offline, tmp_path):
    """Reentrancy is rejected even across runner instances."""
    create, started, release = offline
    session = Session()
    session.config.cwd = str(tmp_path)
    emit = AsyncMock()
    query = asyncio.create_task(AgentTurnRunner().run_once(session, "first", emit))
    await started.wait()
    with pytest.raises(RuntimeError, match="already active"):
        await AgentTurnRunner().run_once(session, "overlap", emit)
    release.set()
    assert await query == 2
    assert session.state == SessionState.IDLE
    assert session.save_context().native_session_id == "native"
    assert await AgentTurnRunner().run_once(session, "second", emit) == 2
    assert [call.kwargs["resume"] for call in create.call_args_list] == [None, "native"]
    assert session.config.cwd == str(tmp_path)
    assert emit.await_count == 4


@pytest.mark.parametrize("action", ["fail", "stop", "cancel"])
async def test_query_termination(offline, action):
    """Only a driver failure synthesizes the error tail."""
    create, started, release = offline
    session = Session()
    emit = AsyncMock()
    task = asyncio.create_task(AgentTurnRunner().run_once(session, action, emit))
    await started.wait()
    if action == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert session.consume_resume_reprompt()
        emit.assert_not_awaited()
    elif action == "stop":
        await session.stop()
        release.set()
        assert await task == 1
        assert session.state == SessionState.STOPPED
        create.return_value.kill.assert_awaited_once()
        emit.assert_not_awaited()
    else:
        release.set()
        assert await task == 2
        assert [call.args[0].event_type for call in emit.await_args_list] == [
            EventType.ERROR,
            EventType.ITERATION_END,
        ]
        assert emit.await_args_list[-1].args[0].data == {"reason": "internal_error"}
    assert not session.query_busy
