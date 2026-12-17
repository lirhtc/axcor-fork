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

"""验收脚本已决定但还未派发时恢复。"""

import asyncio

from workflow_controller.core.run_host import RunHost
from workflow_controller.core.workflow_decisions import DecisionStore
from workflow_controller.plugin.run_driver import StartProcess

from .test_run_plane_switch import SwitchEnv, _await_run_status, _direct_start_run


async def test_verify_interrupted_before_dispatch(tmp_path, monkeypatch):
    """用旧宿主的派发断点和同库新宿主验证真正的 bash 调用次数。"""
    env = SwitchEnv(tmp_path)
    path = env.write_workflow(
        [
            {
                "id": "A",
                "task_type": "bash",
                "command": "echo work >> work-count",
                "depends_on": [],
                "acceptance": {
                    "enabled": True,
                    "type": "script",
                    "script": "echo verify >> verify-count",
                    "max_retries": 0,
                },
            }
        ]
    )
    started = asyncio.Event()
    orig = RunHost.process_command

    async def cut(host, run_id, key, action, bindings):
        """在旧应用发给内核之前中断。"""
        if action.context == "node=A/verify":
            started.set()
            raise asyncio.CancelledError
        await orig(host, run_id, key, action, bindings)

    with monkeypatch.context() as patch:
        patch.setattr(RunHost, "process_command", cut)
        run = await _direct_start_run(env, path)
        await asyncio.wait_for(started.wait(), 8)
        await env.coord.shutdown()
    store = DecisionStore(env.store.db_path)
    pending = store.pending(run.run_id)
    assert len(pending) == 1 and isinstance(pending[0][1], StartProcess)
    rebooted = SwitchEnv(tmp_path)
    try:
        await rebooted.recover()
        await _await_run_status(rebooted, run.run_id, {"completed"})
        assert (tmp_path / "wd" / "work-count").read_text().splitlines() == ["work"]
        assert (tmp_path / "wd" / "verify-count").read_text().splitlines() == ["verify"]
        assert not store.pending(run.run_id)
    finally:
        await rebooted.coord.shutdown()
