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

"""身份检查和派发中断。"""

import asyncio

import pytest

from workflow_controller.core.command_store import CommandStore
from workflow_controller.core.run_host import RunHost
from workflow_controller.plugin.run_driver import SessionSpec

from .test_run_coordinator import Harness


async def test_one_claim_and_lost_reply(tmp_path):
    """接受后可继续，执行后丢结果不重发。"""
    path = tmp_path / "events.db"
    store = CommandStore(path)
    cmd, created = store.accept_once("r", "k", {"a": 1}, "sa")
    assert created and cmd.state == "accepted"
    assert not CommandStore(path).accept_once("r", "k", {"a": 1}, "sa")[1]
    assert (
        sum(await asyncio.gather(*(asyncio.to_thread(store.claim, "r", "k") for _ in range(8))))
        == 1
    )
    assert CommandStore(path).get("r", "k").state == "unknown"
    with pytest.raises(PermissionError):
        store.get("other", "k")
    with pytest.raises(ValueError):
        store.accept_once("r", "k", {}, "sa")
    store.finish("r", "k", {"id": "sa"})
    assert CommandStore(path).get("r", "k").result == {"id": "sa"}


async def test_host_session_reply_replay(tmp_path):
    """真实宿主和会话替身，重发同一个键只激活一次。"""
    h = Harness(tmp_path)
    run = await h.coord.create_run("r")
    host = RunHost(h.so, h.store, h.affiliation, lambda *args: None, lambda _: tmp_path, h.bus)
    args = (run.run_id, "key", SessionSpec("slow", "prompt", str(tmp_path)), "executor", "A")
    first = await host.session_command(*args)
    assert first.result["session_id"] == "s1"
    assert await host.session_command(*args) == first
    assert len(h.so.started) == 1
    await h.coord.shutdown()
