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

"""脚本后端迟到、重复回执和旧定时器回调。"""

import asyncio
from pathlib import Path

import pytest

from workflow_controller.core import run_host
from workflow_controller.core.process_manager import ProcessManager
from workflow_controller.core.run_host import RunHost
from workflow_controller.plugin.run_driver import ProcessExit

from .test_run_host_process import FakeBus, FakeSO


def test_timer_versions_never_fire_other_registration() -> None:
    manager = ProcessManager()
    old = manager.arm("r", "t")
    new = manager.arm("r", "t")
    assert not manager.consume("r", "t", old)
    assert not manager.consume("s", "t", new)
    assert manager.consume("r", "t", new)
    assert not manager.consume("r", "t", new)


async def test_stop_before_spawn_returns(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    notes = []
    host = RunHost(
        FakeSO(tmp_path),
        None,
        None,
        lambda rid, note: notes.append(note),
        lambda rid: tmp_path,
        FakeBus(),
    )
    started, release = asyncio.Event(), asyncio.Event()
    spawn = asyncio.create_subprocess_exec

    async def blocked(*args, **kwargs):
        started.set()
        await release.wait()
        return await spawn(*args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", blocked)
    monkeypatch.setattr(run_host, "STOP_DRAIN_TIMEOUT_S", 0.01)
    pid = host.start_process("r", "sleep 5", str(tmp_path), context="a")
    async with asyncio.timeout(5):
        await started.wait()
        await host.kill_processes("r")
        assert not host.processes_quiet("r")
        release.set()
        await host.drain_process_spawns("r", 4)
    assert host.processes_quiet("r")
    await host.kill_processes("r")
    exits = [note for note in notes if isinstance(note, ProcessExit)]
    assert len(exits) == 1 and exits[0].proc_id == pid
    assert exits[0].exit_mark == "plane_killed"
