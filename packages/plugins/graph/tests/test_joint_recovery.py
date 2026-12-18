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

"""两个真实 Run 成员在暂停期回滚，换宿主后继续执行。"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from workflow_controller.api.core_api import boot
from workflow_controller.api.run_api import RunApiInvalidStateError
from workflow_controller.config.settings import AppConfig
from workflow_controller.core.workspace.manager import WorkspaceManager
from workflow_controller.core.workspace.oplog import OperationPhase, SagaOplog
from workflow_controller.core.workspace.repository import WorkspaceRepository
from workflow_controller.hooks.server import HookServer
from workflow_controller.plugin.base import PluginConfig
from workflow_controller.plugin.registry import PluginRegistry
from workflow_controller.plugin.run_driver import ProcessExit, SessionActivated
from workflow_controller.plugins.graph.driver.engine import GraphDriver
from workflow_controller.plugins.graph.plugin import GRAPH_FORMAT, GraphPlugin
from workflow_controller.session.session import Session


async def _boot(root):
    """用同一临时项目的新实例恢复会话、归属、驱动和工作区。"""
    return await boot(
        AppConfig(
            project_dir=str(root), hook_server={"enabled": True}, reviewer={"enabled": False}
        ),
        root / "config.yaml",
        settings_dir=root,
    )


@pytest.mark.parametrize("interrupt", ["prepare", "checkout", "execute", "finish"])
async def test_paused_agent_rollback_and_reboot(tmp_path, monkeypatch, interrupt):
    """已停旧成员不再激活，独立兄弟保留原工作区和结果。"""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(HookServer, "start", AsyncMock())
    config = PluginConfig(name="graph", version="0.1.0", enabled=True)
    monkeypatch.setattr(
        PluginRegistry, "discover", lambda _: [(config, tmp_path / "graph.yaml", GraphPlugin)]
    )
    queries = asyncio.Queue()
    active = set()
    received = []
    decide = GraphDriver.decide

    def track(self, world, notifications):
        """跨宿主记录实际送达驱动的回执。"""
        received.extend(notifications)
        return decide(self, world, notifications)

    monkeypatch.setattr(GraphDriver, "decide", track)

    async def query(self, prompt, iteration=1):
        """替代外部模型，保留生产循环和暂停、停止、取消清理。"""
        active.add(self.id)
        queries.put_nowait((self.id, Path(self.config.cwd)))
        try:
            await asyncio.Future()
            yield
        finally:
            active.remove(self.id)

    monkeypatch.setattr(Session, "query", query)
    source = tmp_path / "program"
    source.mkdir()
    work = tmp_path / "work"
    work.mkdir()
    program = source / "workflow.yaml"
    program.write_text("""workflow: pair
max_parallel: 2
work_dir: .
traceback:
  enabled: true
nodes:
  - id: seed
    task_type: bash
    command: echo $$ > seed.pid
    acceptance: {enabled: false}
  - id: a
    depends_on: [seed]
    task_type: agent
    acceptance: {enabled: true, type: script, script: test -f a.txt}
  - id: b
    depends_on: [seed]
    task_type: agent
    acceptance: {enabled: true, type: script, script: test -f b.txt}
""")
    interrupted = asyncio.Event()
    begin = SagaOplog.begin
    commit = WorkspaceRepository.commit_workspace_state
    abandon = WorkspaceManager.abandon_scope
    pending = None

    async def begin_then_interrupt(self, **kwargs):
        """建区意图已落盘，尚未检出。"""
        nonlocal pending
        op = await begin(self, **kwargs)
        if interrupt == "checkout" and not interrupted.is_set():
            pending = op
        if interrupt == "prepare" and not interrupted.is_set():
            interrupted.set()
            raise asyncio.CancelledError
        return op

    async def interrupt_checkout(self, path, message):
        """首次检出已完成，尚未提交建区基线。"""
        if interrupt == "checkout" and not interrupted.is_set():
            assert path.is_dir() and await self.resolve_ref(
                f"refs/heads/{pending.metadata['branch']}"
            )
            interrupted.set()
            raise asyncio.CancelledError
        return await commit(self, path, message)

    async def abandon_then_interrupt(self, request):
        """废弃已经落账、工作区已释放，但回执尚未交付。"""
        result = await abandon(self, request)
        if interrupt == "finish" and not interrupted.is_set():
            interrupted.set()
            raise asyncio.CancelledError
        return result

    monkeypatch.setattr(SagaOplog, "begin", begin_then_interrupt)
    monkeypatch.setattr(WorkspaceRepository, "commit_workspace_state", interrupt_checkout)
    monkeypatch.setattr(WorkspaceManager, "abandon_scope", abandon_then_interrupt)
    orch, api = await _boot(tmp_path)
    try:
        run = await api.run.start(
            str(program), program, fmt=GRAPH_FORMAT, work_dir=str(work), max_parallel=2
        )
        rid = run.run_id
        tree_dir = work / ".workflow-controller" / "scopes" / rid
        if interrupt in {"prepare", "checkout"}:
            await asyncio.wait_for(interrupted.wait(), 10)
            await orch.shutdown()
            if interrupt == "prepare":
                (intent,) = await SagaOplog(tree_dir).pending_operations()
            else:
                intent = pending
            orch, api = await _boot(tmp_path)
            settled = await SagaOplog(tree_dir).get(intent.client_op_id)
            assert settled.phase is OperationPhase.ABANDONED
            if interrupt == "checkout":
                repo = WorkspaceRepository(work, rid)
                assert not repo.workspace_dir_for(intent.metadata["scope_id"]).exists()
                assert not await repo.resolve_ref(f"refs/heads/{intent.metadata['branch']}")
        async with asyncio.timeout(10):
            paths = dict([await queries.get(), await queries.get()])
            while True:
                snapshot = await api.run.driver_snapshot(rid)
                nodes = snapshot["state"]["nodes"]
                if (
                    all(nodes[key].get("workflow_controller_session_id") for key in ("a", "b"))
                    and sum(isinstance(n, SessionActivated) for n in received) >= 2
                ):
                    break
                await asyncio.sleep(0.01)
        a, b = (nodes[key]["workflow_controller_session_id"] for key in ("a", "b"))
        assert active == {a, b}
        (paths[a] / "a.txt").write_text("old")
        (paths[b] / "b.txt").write_text("keep")
        if interrupt == "execute":
            task = api.run._coord.get_run_task(rid)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            await orch.shutdown()
            assert not active
            orch, api = await _boot(tmp_path)
            async with asyncio.timeout(10):
                assert dict([await queries.get(), await queries.get()]) == paths
        await api.run.pause(rid)
        assert not active
        await api.run.request_run_rollback(rid, node_id="a", client_op_id="redo", expected_epoch=1)
        if interrupt == "finish":
            await asyncio.wait_for(interrupted.wait(), 10)
            await orch.shutdown()
            assert not paths[a].exists()
            orch, api = await _boot(tmp_path)
        async with asyncio.timeout(10):
            while True:
                receipt = await api.run.get_run_operation(rid, "redo")
                assert receipt["phase"] != "failed", receipt
                if receipt["phase"] == "succeeded":
                    break
                await asyncio.sleep(0.01)
        assert receipt["reset"] == ["a"]
        assert not paths[a].exists()
        assert (paths[b] / "b.txt").read_text() == "keep"
        assert (await api.run.get_run(rid)).status == "paused"
        assert not active and queries.empty()
        assert orch.affiliation.resolve(a).run_id == rid
        assert orch.affiliation.resolve(b).run_id == rid
        await api.run.resume(rid)
        async with asyncio.timeout(10):
            resumed = dict([await queries.get(), await queries.get()])
        assert set(resumed) == active
        assert a not in resumed and resumed[b] == paths[b]
        assert not paths[a].exists()
        assert (resumed[b] / "b.txt").read_text() == "keep"
        (new_a,) = resumed.keys() - {b}
        assert not (resumed[new_a] / "a.txt").exists()
        with pytest.raises(RunApiInvalidStateError):
            await api.run.resume_session(rid, a)
        async with asyncio.timeout(10):
            while not any(
                isinstance(n, SessionActivated) and n.session_id == new_a for n in received
            ):
                await asyncio.sleep(0.01)
        await api.run.stop(rid)
        activated = [n.session_id for n in received if isinstance(n, SessionActivated)]
        assert activated.count(new_a) == 1
        assert activated.count(a) == activated.count(b) == (2 if interrupt == "execute" else 1)
        (exit_note,) = [n for n in received if isinstance(n, ProcessExit)]
        assert exit_note.returncode == 0
        events = orch.event_router.default_store.get_run_events_sync(rid)
        assert sum(row["event_type"] == "process_exit" for row in events) == 1
        assert sum(row["event_type"] == "node_rollback" for row in events) == 1
        with pytest.raises(ProcessLookupError):
            os.kill(int((work / "seed.pid").read_text()), 0)
        assert not orch.running_loop_sessions()
        assert set(await orch.run_store.list_session_ids(rid)) == {a, b, new_a}
        assert not await SagaOplog(tree_dir).pending_operations()
        assert not active and queries.empty()
    finally:
        await orch.shutdown()
