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

"""用离线 Driver、真实 Session 和 Git 检查撤回后的旧会话。"""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from .run_plane_helpers import GraphRunPlaneEnv, await_graph_status, await_operation_succeeded
from .test_workspace_run_plane import _write_traceback_workflow


class LocalDriver:
    """可控、无模型的测试驱动，只有收到测试代码放行信号才返回。"""

    def __init__(self):
        self.gates = {}
        self.queries = []

    def create_driver(self, *args, **kwargs):
        """每个查询获得独立的测试驱动实例，共享按会话编号管理的记录。"""
        from copy import copy

        return copy(self)

    def refresh_hooks(self, *args, **kwargs):
        pass

    def prepare_model_and_env(self, *args, **kwargs):
        return "offline-test", {}

    async def prepare_execution(self, *args, **kwargs):
        pass

    async def stop(self):
        pass

    async def kill(self):
        pass

    async def query(self, prompt, *, session_id, cwd, iteration, **kwargs):
        from workflow_controller.session.events import Event, EventType

        path = Path(cwd)
        self.queries.append(
            {
                "session_id": session_id,
                "iteration": iteration,
                "cwd": path.name,
                "cwd_exists": path.is_dir(),
            }
        )
        await self.gates.setdefault(session_id, asyncio.Event()).wait()
        yield Event.create(
            session_id=session_id,
            iteration=iteration,
            event_type=EventType.ASSISTANT_MESSAGE,
            data={"content": []},
        )


def real_env(tmp: Path):
    from workflow_controller.config.settings import AppConfig, HookServerConfig, ReviewerConfig
    from workflow_controller.core.orchestrator import Orchestrator
    from workflow_controller.core.run_coordinator import RunCoordinator
    from workflow_controller.plugin.base import PluginConfig
    from workflow_controller.plugin.context import PluginContext, PluginServices
    from workflow_controller.plugins.graph.plugin import GraphPlugin

    class RealEnv(GraphRunPlaneEnv):
        def __init__(self):
            self.tmp = tmp
            config = AppConfig(
                project_dir=str(tmp),
                runtime="opencode",
                reviewer=ReviewerConfig(enabled=False),
                hook_server=HookServerConfig(enabled=False),
            )
            self.so = Orchestrator(config, default_project_dir=tmp)
            self.bus = self.so.bus
            self.store = self.so.run_store
            self.affiliation = self.so.affiliation
            self.plugin = GraphPlugin(
                PluginConfig(name="graph", version="0.1.0", enabled=True), tmp / "config.yaml"
            )
            services = PluginServices(
                find_plugin=lambda name: self.plugin if name == "graph" else None
            )
            self.plugin.install(
                PluginContext(
                    bus=self.bus,
                    type_registry=self.bus.type_registry,
                    hook_server=MagicMock(),
                    work_dir=tmp,
                    services=services,
                )
            )
            self.coord = RunCoordinator(
                orchestrator=self.so,
                run_store=self.store,
                bus=self.bus,
                driver_factories=self.plugin.get_run_driver_factories(),
                affiliation=self.affiliation,
            )

    return RealEnv()


async def until(predicate):
    """按状态等待，避免依赖固定延时猜测回执已到达。"""
    async with asyncio.timeout(30):
        while not predicate():
            await asyncio.sleep(0.025)


async def scenario(env, driver, rid, withdraw):
    so, coord = env.so, env.coord

    def node(name):
        return env.node_info(rid, name)

    def sid(name):
        return node(name).get("workflow_controller_session_id")

    def gate(name):
        member = sid(name)
        if not member:
            return None
        return driver.gates.get(member)

    await until(lambda: gate("a") and gate("b"))
    scopes = await coord.list_run_scopes(rid)
    bases = {
        row["owner_ref"]: row["integration_base_commit"]
        for row in scopes
        if row["owner_ref"] in {"a", "b"}
    }
    assert bases["a"] and bases["a"] == bases["b"]
    first_a = sid("a")
    for name in ("a", "b"):
        (Path(node(name)["workspace_path"]) / f"{name}.txt").write_text(name, encoding="utf-8")
        gate(name).set()
        await until(lambda name=name: node(name)["status"] == "passed")
    await until(lambda: gate("d"))
    old = sid("d")
    old_workspace = Path(node("d")["workspace_path"])
    assert all((old_workspace / f"{n}.txt").is_file() for n in ("a", "b"))
    await coord.pause_run(rid)
    await await_graph_status(env, rid, {"paused"})
    assert not so.has_running_runtime(old)
    if not withdraw:
        await coord.resume_run(rid)
        await until(lambda: sum(q["session_id"] == old for q in driver.queries) == 2)
        assert old_workspace.is_dir()
        return

    so.resume_session = AsyncMock(wraps=so.resume_session)
    await coord.request_driver_op(
        rid,
        "rollback_node",
        {
            "node_id": "a",
            "client_op_id": "reset-A",
            "expected_epoch": 1,
            "expected_root_epoch": 1,
        },
    )
    result = await await_operation_succeeded(env, rid, "reset-A")
    assert sorted(result["reset"]) == ["a", "d"] and node("b")["status"] == "passed"
    assert result["rebuild"] == "deferred" and not old_workspace.exists()
    assert (env.tmp / "wd/b.txt").is_file()
    await coord.resume_run(rid)
    await until(lambda: gate("a") and sid("a") != first_a)
    assert sum(q["session_id"] == old for q in driver.queries) == 1, driver.queries
    assert sum(q["session_id"] == sid("a") for q in driver.queries) == 1
    assert node("d")["status"] == "pending" and sid("d") is None
    assert all(call.args[0] != old for call in so.resume_session.await_args_list)

    from workflow_controller.core.runs import MemberResumeDeniedError, RunStore

    reopened = RunStore(env.store.db_path)
    try:
        assert await reopened.copy_retired(rid, old)
        assert not await reopened.copy_retired(rid, sid("a"))
    finally:
        reopened.close()
    with pytest.raises(MemberResumeDeniedError):
        await coord.resume_run_session(rid, old)
    assert not await coord.send_run_session(rid, old, "queued")
    with pytest.raises(ValueError, match="已废弃"):
        await so.resume_session(old)
    assert sum(q["session_id"] == old for q in driver.queries) == 1


@pytest.mark.parametrize("withdraw", [True, False])
async def test_paused_copy(tmp_path: Path, withdraw: bool):
    tmp = tmp_path
    driver = LocalDriver()
    with patch("workflow_controller.driver.factory.create_driver", driver.create_driver):
        env = real_env(tmp)
        await env.so.start()
        try:
            wf = _write_traceback_workflow(
                tmp,
                [
                    {
                        "id": n,
                        "task_type": "agent",
                        "depends_on": ["a", "b"] if n == "d" else [],
                        "acceptance": {
                            "enabled": True,
                            "type": "script",
                            "script": f"test -f {n}.txt",
                        },
                    }
                    for n in ("a", "b", "d")
                ],
            )
            rid = await env.start_graph_run(yaml_path=wf)
            try:
                await scenario(env, driver, rid, withdraw)
            finally:
                await env.coord.stop_run(rid)
        finally:
            await env.coord.shutdown()
            await env.so.shutdown()
