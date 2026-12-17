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

"""An enrolled workflow needs a fresh controller after restart."""

import asyncio

from workflow_controller.core.control_leases import ControlLeases
from workflow_controller.core.program_packager import ProgramPackager
from workflow_controller.core.program_store import FileProgramStore
from workflow_controller.core.runs import RunStatus
from workflow_controller.core.workflow_decisions import DecisionStore
from workflow_controller.core.workflow_store import SQLiteWorkflowStore

from .test_run_recovery import RecoveryEnv, ResumingFactory


async def test_managed_restart_waits_for_new_controller(tmp_path):
    env = RecoveryEnv(tmp_path, ResumingFactory())
    rid = (await env.store.create("P1", "fake@1")).run_id
    decisions = DecisionStore(env.store.db_path)
    decisions.bind(rid, "application")
    decisions.commit(rid, {"rounds": 1}, 4, [])
    service = ControlLeases(env.store.db_path, lambda actor, run: run == rid)
    env.coord.bind_control(service)
    try:
        FileProgramStore(env.coord.run_data_root, ProgramPackager()).save(rid, env.program)
        old = service.claim(rid, "C1", initial_ready=True)
        original = await env.coord.groups.for_run(rid)
        first = await SQLiteWorkflowStore(env.store).adopt(service, old)
        assert first.activate()
        with first.using():
            await env.store.finish(rid, RunStatus.FAILED)
        reopened = await env.coord.restart_run(rid)
        assert reopened.run_id == rid and reopened.status == RunStatus.RUNNING
        assert env.coord.get_runtime(rid) is None
        assert not env.factory.restore_logs
        assert (await env.coord.groups.for_run(rid)).group_id != original.group_id
        replacement = await env.coord.attach_controller(rid, "C2")
        assert replacement.lease.epoch > old.epoch and replacement.blocked is None
        assert replacement.cursor == 0
        async with asyncio.timeout(5):
            while (await env.store.get(rid)).status == RunStatus.RUNNING:
                await asyncio.sleep(0.01)
        assert (await env.store.get(rid)).status == RunStatus.COMPLETED
        assert len(env.factory.restore_logs) == 1
    finally:
        await env.coord.shutdown()
        env.store.close()
