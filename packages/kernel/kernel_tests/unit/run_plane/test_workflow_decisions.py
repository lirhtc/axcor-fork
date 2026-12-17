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

"""应用恢复的故障边界。"""

import pytest

from workflow_controller.core.run_host import RunHost
from workflow_controller.core.workflow_decisions import DecisionStore
from workflow_controller.plugin.run_driver import SessionSpec, StartSession

from .test_run_coordinator import FakeFactory, Harness


async def test_transaction_rolls_back_and_replays(tmp_path):
    """写入中止、派发前失联、回执丢失均有明确结果。"""
    h = Harness(tmp_path)
    run = await h.store.create("p", "fake@1")
    rid = run.run_id
    store = DecisionStore(h.store.db_path)
    store.bind(rid, "application")
    with pytest.raises(TypeError):
        store.commit(rid, {"state": "bad"}, 9, [object()])
    assert await h.store.load_driver_state(rid) is None
    action = StartSession(SessionSpec("slow", "p", str(tmp_path)))
    (key,) = store.commit(rid, {"round": 1}, 1, [action])
    resumed = DecisionStore(h.store.db_path)
    assert resumed.bind(rid, "legacy") == "application"
    assert resumed.pending(rid) == [(key, action)]
    with resumed.transaction() as conn:
        assert conn.execute("SELECT consumed FROM workflow_decisions").fetchone() == (1,)
    host = RunHost(h.so, h.store, h.affiliation, lambda *args: None, lambda _: tmp_path, h.bus)
    for _ in range(2):
        command = await host.session_command(rid, key, action.spec, action.role, action.context)
        assert command.state == "done"
    assert len(h.so.started) == 1
    resumed.acknowledge(rid, key)
    assert not store.pending(rid)
    await h.coord.shutdown()


async def test_fake_uses_durable_path(tmp_path):
    """完整应用消费两条启动，正常和失败回执均被确认。"""
    h = Harness(tmp_path, FakeFactory("fake@1"))
    try:
        rid = await h.start()
        assert await h.await_terminal(rid) == "failed"
        assert len(h.so.started) == 2
    finally:
        await h.coord.shutdown()
    store = DecisionStore(h.store.db_path)
    assert not store.pending(rid)
    with store.transaction() as conn:
        assert conn.execute(
            "SELECT count(*) FROM kernel_commands WHERE state='done'"
        ).fetchone() == (2,)
