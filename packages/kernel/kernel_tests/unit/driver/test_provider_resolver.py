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

"""Provider-specific interpretation stays behind a common session outcome."""

from unittest.mock import AsyncMock, Mock

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.driver import factory
from workflow_controller.driver.protocol import SubscriptionBinding
from workflow_controller.driver.provider_resolver import ProviderResolver
from workflow_controller.session.events import Event, EventType
from workflow_controller.session.session import Session, SessionState


def test_recorded_identity_and_wrapper_rules(tmp_path):
    """Resume within one subscription only and reject incompatible CLI options."""
    config = SessionConfig(name="worker", provider_index=0, codex_subscription_home=str(tmp_path))
    directory = Mock()
    directory.get_provider_count.return_value = 1
    directory.resolve_provider_binding.return_value = SubscriptionBinding(tmp_path)
    resolver = ProviderResolver(config, directory)
    binding = resolver.worker_binding("codex_cli", native_session_id="one", fresh=False)
    assert binding == resolver.query_binding()
    config.cli_wrapper = "cpx"
    with pytest.raises(ValueError, match="wrappers"):
        resolver.worker_binding("codex_cli", native_session_id="one", fresh=False)
    directory.resolve_provider_binding.return_value = SubscriptionBinding(tmp_path / "changed")
    with pytest.raises(ValueError, match="different authentication"):
        resolver.query_binding()


@pytest.mark.parametrize("recover", [False, True])
def test_codex_exit_keeps_original_stream(recover):
    """A successful step repairs an earlier error, preserving the exit event as sent."""
    config = SessionConfig(name="worker", codex_subscription_home="/subscription")
    result = ProviderResolver(config, None).result()
    result.observe(Event.create("s", 1, EventType.ERROR, {"error": "fault"}))
    if recover:
        result.observe(Event.create("s", 1, EventType.STEP_FINISH, {"is_error": False}))
    end = Event.create("s", 1, EventType.ITERATION_END, {"reason": "proc_exit"})
    assert result.observe(end) == ("proc_exit" if recover else "error")
    assert end.data["reason"] == "proc_exit"


@pytest.mark.parametrize("action", ["pause", "stop", "fail"])
async def test_standard_late_error_after_user_action(monkeypatch, action):
    """Respect stop priority even for a non-Codex driver."""
    session = Session()

    async def query(*args, **kwargs):
        """Model two independent delivery times."""
        yield Event.create(session.id, 1, EventType.ERROR, {"error": "fault"})
        yield Event.create(session.id, 1, EventType.ITERATION_END, {"reason": "error"})

    driver = Mock(query=query, stop=AsyncMock(), kill=AsyncMock())
    driver.prepare_model_and_env.return_value = ("", {})
    monkeypatch.setattr(factory, "create_driver", Mock(return_value=driver))
    async for event in session.query("test"):
        if event.event_type == EventType.ERROR:
            if action == "pause":
                await session.pause()
            elif action == "stop":
                await session.stop()
    if action == "fail":
        assert session.state == SessionState.FAILED
        assert session.last_error == "fault"
    else:
        assert session.stop_reason == "user_pause"
        assert session.state != SessionState.FAILED
