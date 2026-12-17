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

"""Adopt a persisted application with a new controller in the same kernel."""

import asyncio
from dataclasses import replace

import pytest

from workflow_controller.core.command_store import CommandStore
from workflow_controller.core.control_leases import ControlLeases
from workflow_controller.core.kernel_recovery import KernelRecovery
from workflow_controller.core.program_packager import ProgramPackager
from workflow_controller.core.program_store import FileProgramStore
from workflow_controller.core.runs import RunStatus
from workflow_controller.core.workflow_decisions import DecisionStore
from workflow_controller.core.workflow_store import SQLiteWorkflowStore
from workflow_controller.plugin.run_driver import SessionSpec, StartSession

from .test_run_recovery import RecoveryEnv, ResumingFactory


@pytest.fixture
async def site(tmp_path):
    """Prepare one driver snapshot and an authorized, controllable clock."""
    env = RecoveryEnv(tmp_path, ResumingFactory())
    run = await env.store.create("P1", "fake@1")
    rid = run.run_id
    decisions = DecisionStore(env.store.db_path)
    decisions.bind(rid, "application")
    decisions.commit(rid, {"rounds": 1}, 4, [])
    now = [1]
    service = ControlLeases(
        env.store.db_path,
        lambda actor, run: actor in {"C1", "C2", "C3"},
        clock=lambda: now[0],
        ttl=10,
    )
    env.coord.bind_control(service)
    try:
        yield env, decisions, rid, now, service
    finally:
        await env.coord.shutdown()
        env.store.close()


async def test_real_replacement_spawns_once_with_original_identity(site):
    """A crash after claim leaves the same program and group available for C2."""
    env, _, rid, now, service = site
    FileProgramStore(env.coord.run_data_root, ProgramPackager()).save(rid, env.program)
    before = await env.coord.groups.for_run(rid)
    service.claim(rid, "C1")
    now[0] += 10
    state = await env.coord.attach_controller(rid, "C2")
    assert state.blocked is None
    assert state.lease.epoch == 2
    assert state.cursor == 4
    assert state.snapshot == {"rounds": 1}
    async with asyncio.timeout(5):
        while (await env.store.get(rid)).status == RunStatus.RUNNING:
            await asyncio.sleep(0.01)
    assert (await env.store.get(rid)).status == RunStatus.COMPLETED
    assert (await env.coord.groups.for_run(rid)).group_id == before.group_id
    assert [entry[0] for entry in env.factory.restore_logs] == [rid]


async def test_lost_reply_and_version_race(site):
    """A C1 write fails even before C2 is ready, and a stale C2 view cannot overwrite."""
    env, decisions, rid, now, service = site
    workflows = SQLiteWorkflowStore(env.store)
    first = await workflows.adopt(service, service.claim(rid, "C1"))
    assert first.activate()
    action = StartSession(SessionSpec("B", "work", "."))
    with first.using():
        (key,) = decisions.commit(rid, {"rounds": 2}, 1, [action])
        commands = CommandStore(env.store.db_path)
        commands.accept_once(rid, key, {}, "session:B")
        assert commands.claim(rid, key)
        commands.finish(rid, key, {"session_id": "B"})
        now[0] += 10
        second = await workflows.adopt(service, service.claim(rid, "C2"))
        with pytest.raises(PermissionError):
            await workflows.save(rid, {"stale": True}, history=False)
        with pytest.raises(PermissionError):
            decisions.acknowledge(rid, key)
    assert second.pending == (key,)
    assert second.cursor == 5
    assert commands.get(rid, key).result == {"session_id": "B"}
    assert not commands.claim(rid, key)
    assert second.activate()
    stale = replace(second)
    with second.using():
        decisions.acknowledge(rid, key)
    with stale.using(), pytest.raises(PermissionError, match="version"):
        decisions.commit(rid, {"stale": True}, 1, [])
    assert await workflows.load(rid) == {"rounds": 2}
    now[0] += 10
    third = await workflows.adopt(service, service.claim(rid, "C3"))
    assert third.pending == ()
    assert third.lease.epoch == 3


@pytest.mark.parametrize("reason", ["paused", "stopped", "unknown", "missing"])
async def test_replacement_cannot_override_intent_or_unconfirmed_effect(site, reason):
    """Never let driver recovery bypass earlier stop, pause or unknown results."""
    env, _, rid, now, service = site
    if reason == "paused":
        await env.store.update_pause_state(rid, "paused", "user_pause")
    if reason == "stopped":
        await env.coord.groups.request_stop(rid)
    if reason == "unknown":
        with service.using(service.claim(rid, "C1", initial_ready=True)):
            service.begin_effect(rid, "publish")
        # A fresh service must not forget an unconfirmed publication.
        recovery = KernelRecovery(env.store)
        await recovery.restore(lambda _: asyncio.sleep(0))
        assert recovery.observations[rid].blocked
        now[0] += 10
    state = await env.coord.attach_controller(rid, "C2")
    assert state.blocked
    with service.using(state.lease):
        assert not env.coord.groups.admission_open(rid)
    assert not env.factory.restore_logs
    if reason == "paused":
        assert (await env.store.get(rid)).pause_reason == "user_pause"
