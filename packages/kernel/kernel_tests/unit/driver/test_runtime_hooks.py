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

"""Exercise independent driver approvals and the legacy compatibility bridge."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from workflow_controller.driver.runtime_hooks import RuntimeHooks


async def test_pre_tool_approval_runs_once_and_denial_executes_nothing(orch):
    """Two requests for a single tool share a decision, including while pending."""
    started = asyncio.Event()
    release = asyncio.Event()
    tool = AsyncMock()
    calls = []

    async def deny(call):
        """Hold the tool exactly at approval."""
        calls.append(call)
        started.set()
        await release.wait()
        return {"hookSpecificOutput": {"permissionDecision": "deny"}}

    orch.runtime_hooks.register("pre_tool_use", deny)
    with pytest.raises(ValueError, match="duplicate"):
        orch.runtime_hooks.register("pre_tool_use", deny)
    hooks = orch.make_driver_hooks("test")

    async def invoke():
        """Act on the native SDK response before executing the tool."""
        data = {"tool_name": "AskUserQuestion", "tool_use_id": "q1"}
        result = await hooks.on_pre_tool_use("test", data)
        if result["hookSpecificOutput"]["permissionDecision"] != "deny":
            await tool()

    first = asyncio.create_task(invoke())
    await started.wait()
    second = asyncio.create_task(invoke())
    await asyncio.sleep(0)
    tool.assert_not_awaited()
    release.set()
    await asyncio.gather(first, second)
    await invoke()
    tool.assert_not_awaited()
    assert len(calls) == 1
    assert calls[0].session_id == "test"
    assert calls[0].request_id == "q1"


@pytest.mark.parametrize("ending", ["cancel", "timeout", "stale", "error"])
async def test_blocked_approval_never_leaks_to_later_turns(ending):
    """Cancellation, deadlines, handler errors and turn changes cannot grant access."""
    hooks = RuntimeHooks()
    iteration = 1
    entered = asyncio.Event()
    release = asyncio.Event()
    legacy = AsyncMock()

    async def handler(call):
        """Use a single bounded approval in place of the older decision source."""
        entered.set()
        if ending == "error":
            raise ValueError("fault")
        await release.wait()
        return {"approved": call.iteration}

    hooks.register("pre_tool_use", handler, timeout=0.02 if ending == "timeout" else None)

    async def invoke():
        """Keep the same tool ID to exercise stale result isolation."""
        return await hooks.invoke(
            "pre_tool_use",
            "s",
            "c",
            {"tool_use_id": "id"},
            current_iteration=lambda: iteration,
            legacy=legacy,
        )

    task = asyncio.create_task(invoke())
    await entered.wait()
    if ending == "cancel":
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    elif ending == "timeout":
        with pytest.raises(TimeoutError):
            await task
    elif ending == "stale":
        iteration += 1
        release.set()
        with pytest.raises(RuntimeError, match="expired"):
            await task
        assert await invoke() == {"approved": 2}
    else:
        with pytest.raises(ValueError, match="fault"):
            await task
    legacy.assert_not_awaited()


async def test_replaying_tool_events_does_not_reenter_approval(orch):
    """Only the dedicated request can trigger an approval."""
    from workflow_controller.session.events import Event, EventType

    approve = AsyncMock(return_value={"ok": True})
    orch.runtime_hooks.register("pre_tool_use", approve)
    hooks = orch.make_driver_hooks("test")
    data = {"tool_name": "AskUserQuestion", "tool_use_id": "q1"}
    assert await hooks.on_pre_tool_use("test", data) == {"ok": True}
    event = Event.create("test", 1, EventType.TOOL_USE, data)
    await orch.bus.emit_ephemeral(event)
    await orch.bus.emit_ephemeral(event)
    approve.assert_awaited_once()
