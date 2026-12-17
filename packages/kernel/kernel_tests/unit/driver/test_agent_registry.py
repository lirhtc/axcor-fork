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

"""Exercise trusted registration through the existing public factory."""

from unittest.mock import Mock

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.driver import factory
from workflow_controller.driver.claude_sdk import ClaudeSDKDriver
from workflow_controller.driver.registry import AgentFactory, AgentRegistry
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session


def test_discovery_does_not_load_components(monkeypatch):
    """Absent optional dependencies fail only when constructing the driver."""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)
    create = Mock(side_effect=ImportError("missing plugin"))
    agent = AgentFactory("new", create, ("other",), probe=lambda: False)
    with pytest.raises(ValueError, match="duplicate"):
        AgentRegistry([agent, AgentFactory("other", create)])
    empty = AgentRegistry([])
    with pytest.raises(ValueError, match="Unknown runtime"):
        empty.create("new")
    registry = AgentRegistry([agent])
    with factory.using_registry(registry):
        assert registry.describe() == ("new", "other")
        assert registry.probe_local("other") is False
        create.assert_not_called()
        with pytest.raises(ImportError, match="missing plugin"):
            factory.create_driver("other")
    assert isinstance(factory.create_driver("claude_code"), ClaudeSDKDriver)


async def test_new_runtime_available_to_unmodified_session(monkeypatch):
    """An injected name works with the original async iterator API."""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)

    async def query(prompt, *, session_id, iteration, **kwargs):
        """Yield only one boundary and never launch an agent."""
        yield Event.create(session_id, iteration, EventType.ITERATION_END)

    driver = Mock(query=query)
    driver.prepare_model_and_env.return_value = ("", {})
    create = Mock(return_value=driver)
    session = Session(config=SessionConfig(name="test", runtime="offline"))
    with factory.using_registry(AgentRegistry([AgentFactory("offline", create)])):
        events = [event async for event in session.query("test")]
    assert [event.event_type for event in events] == [EventType.ITERATION_END]
    create.assert_called_once()
    assert "offline" not in factory.active_registry().describe()
