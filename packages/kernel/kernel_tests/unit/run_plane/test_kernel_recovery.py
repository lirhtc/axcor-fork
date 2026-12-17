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

"""A resource-only restart must never invoke a workflow factory."""

import asyncio
import shutil
from unittest.mock import AsyncMock

import pytest

from workflow_controller.core.command_store import CommandStore
from workflow_controller.core.kernel_recovery import KernelRecovery
from workflow_controller.core.runs import RunStatus, RunStore

from .test_run_recovery import RecoveryEnv, ResumingFactory


async def test_resource_scan_precedes_application_classification(tmp_path):
    """Copy a closed database then recover resources without application dispatch."""
    original = tmp_path / "original"
    original.mkdir()
    store = RunStore(original / "events.db")
    pending = await store.create("program", "fake@1", status=RunStatus.PENDING)
    active = await store.create("program", "fake@1")
    await store.attach_session(active.run_id, "member")
    commands = CommandStore(store.db_path)
    commands.accept_once(active.run_id, "hello", {}, "session:member")
    assert commands.claim(active.run_id, "hello")
    commands.finish(active.run_id, "hello", {"session_id": "member"})
    store.close()
    candidate = shutil.copytree(original, tmp_path / "candidate")
    env = RecoveryEnv(candidate, ResumingFactory())
    try:
        await env.coord.recover_resources()
        assert not env.factory.restore_logs
        assert (await env.store.get(pending.run_id)).status == RunStatus.PENDING
        assert await env.coord.groups.members(active.run_id) == ["member"]
        facts = env.coord.resources.observations[active.run_id]
        assert facts.commands == (("hello", "done"),)
        assert not facts.blocked
        await env.coord.recover_at_boot(skip={"restore"})
        assert (await env.store.get(pending.run_id)).error == "crash_during_start"
    finally:
        await env.coord.shutdown()
        env.store.close()


@pytest.mark.parametrize("completed", [False, True])
async def test_unconfirmed_process_cannot_start_a_second_writer(tmp_path, completed):
    """A submitted process ID alone does not prove that the old process exited."""
    env = RecoveryEnv(tmp_path, ResumingFactory())
    run = await env.store.create("program", "fake@1")
    commands = CommandStore(env.store.db_path)
    commands.accept_once(run.run_id, "process", {}, "process")
    assert commands.claim(run.run_id, "process")
    if completed:
        commands.finish(run.run_id, "process", {"proc_id": "p4"})
    try:
        await env.coord.recover_at_boot()
        assert env.coord.resources.observations[run.run_id].blocked
        assert not env.coord.groups.admission_open(run.run_id)
        assert not env.factory.restore_logs
        assert (await env.store.get(run.run_id)).status == RunStatus.RUNNING
    finally:
        await env.coord.shutdown()
        env.store.close()


async def test_workspace_recovery_is_awaited_before_admission(tmp_path):
    """The resource-only service doesn't need an installed graph plugin."""
    store = RunStore(tmp_path / "events.db")
    run = await store.create("p", "missing", work_dir=str(tmp_path))
    recovery = KernelRecovery(store)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def restore(record):
        """Simulate a worktree interrupted at the publishing boundary."""
        assert record.run_id == run.run_id
        entered.set()
        await release.wait()

    task = asyncio.create_task(recovery.restore(restore))
    await entered.wait()
    assert recovery.restoring
    with pytest.raises(RuntimeError, match="already running"):
        await recovery.restore(AsyncMock())
    release.set()
    await task
    assert not recovery.restoring
    assert (await store.get(run.run_id)).status == RunStatus.RUNNING
    store.close()
