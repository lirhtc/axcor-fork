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

"""同一进程两个真实宿主和只使用应用接口的客户端。"""

import asyncio
from contextlib import AsyncExitStack

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from workflow_controller.api.core_api import boot, create_core_api
from workflow_controller.api.http.routes import runs_routes, sessions_routes
from workflow_controller.api.session_api import WorkflowSessionOperationError
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.run_coordinator import RunCoordinator
from workflow_controller.event.event_bus import InterceptResult
from workflow_controller.plugin.base import Plugin, PluginConfig
from workflow_controller.plugin.registry import PluginRegistry
from workflow_controller.session.events import EventType

from .application_client import python_client


class Probe(Plugin):
    """经真实装载器注册观察和短路链。"""

    def install(self, ctx):
        """低优先级先注册，验证实际执行次序。"""
        self.ctx = ctx
        self.calls = []
        ctx.bus.observe_awaited(EventType.LOG_MANUAL, self.observe)
        ctx.bus.intercept(EventType.LOG_MANUAL, self.low, priority=1)
        ctx.bus.intercept(EventType.LOG_MANUAL, self.high, priority=10)

    async def high(self, event):
        """高优先级可短路。"""
        self.calls.append("high")
        return InterceptResult("pass" if event.data["prompt"] == "pass" else "block")

    async def low(self, event):
        """仅在高优先级放行时收到事件。"""
        self.calls.append("low")

    async def observe(self, event):
        """观察者总能收到已落库的事件。"""
        self.calls.append(event.data["prompt"])

    def uninstall(self):
        """按原回调注销。"""
        bus = self.ctx.bus
        bus.detach_awaited_observer(EventType.LOG_MANUAL, self.observe)
        bus.detach_interceptor(EventType.LOG_MANUAL, self.low)
        bus.detach_interceptor(EventType.LOG_MANUAL, self.high)


async def test_parallel_clients_and_plugin_reload(tmp_path, monkeypatch):
    """两个不同默认驱动、独立数据库和插件，关闭一端不影响另一端。"""
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER", raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        PluginRegistry,
        "discover",
        lambda self: [(PluginConfig("probe", "1", True), tmp_path / "probe.yaml", Probe)],
    )

    def config(root, runtime):
        """禁用外部服务。"""
        return AppConfig(
            project_dir=str(root),
            runtime=runtime,
            hook_server=HookServerConfig(enabled=False),
            reviewer=ReviewerConfig(enabled=False),
        )

    async with AsyncExitStack() as stack:
        left, a = await boot(
            config(tmp_path, "codex_cli"), tmp_path / "config.yaml", settings_dir=tmp_path
        )
        end_left = AsyncExitStack()
        stack.push_async_callback(end_left.aclose)
        end_left.callback(left.run_store.close)
        end_left.push_async_callback(left.shutdown)
        root = tmp_path / "other"
        root.mkdir()
        right = Orchestrator(config(root, "opencode"))
        await right.start()
        stack.callback(right.run_store.close)
        stack.push_async_callback(right.shutdown)
        coord = RunCoordinator(
            orchestrator=right,
            run_store=right.run_store,
            bus=right.bus,
            driver_factories={},
            affiliation=right.affiliation,
        )
        right.register_shutdown_step(coord.shutdown)
        b = create_core_api(right, root / "config.yaml", coord)
        left.plugin_registry.load(left, None)
        right.plugin_registry.load(right, None)
        first, second = a.plugin_by_name("probe"), b.plugin_by_name("probe")
        assert first.ctx.services.resolve_runtime(None) == "codex_cli"
        assert second.ctx.services.resolve_runtime(None) == "opencode"
        x, y = await asyncio.gather(
            first.ctx.services.create_session(SessionConfig(name="a")),
            second.ctx.services.create_session(SessionConfig(name="b")),
        )
        assert x.default_runtime == "codex_cli" and y.default_runtime == "opencode"
        assert a.session.get_session(y.id) is b.session.get_session(x.id) is None
        assert await asyncio.gather(
            python_client(a, x.id, "one"), python_client(b, y.id, "pass")
        ) == [["one"], ["pass"]]
        assert first.calls == ["high", "one"]
        assert second.calls == ["high", "low", "pass"]
        await end_left.aclose()
        assert a.plugin_by_name("probe") is None
        assert right.reload_plugin("probe")
        replacement = b.plugin_by_name("probe")
        assert replacement is not second
        await replacement.ctx.services.inject_prompt(y.id, "delegated")
        assert await python_client(b, y.id, "again") == ["again"]
        assert replacement.calls == ["high", "delegated", "high", "again"]
        assert second.calls == ["high", "low", "pass"]
        assert first.calls == ["high", "one"]


async def test_http_and_python_share_workflow_guard(tmp_path):
    """同一工作流成员直写拒绝、按成员身份写入成功。"""
    host = Orchestrator(AppConfig(project_dir=str(tmp_path)))
    try:
        coord = RunCoordinator(
            orchestrator=host,
            run_store=host.run_store,
            bus=host.bus,
            driver_factories={},
            affiliation=host.affiliation,
        )
        host.register_shutdown_step(coord.shutdown)
        api = create_core_api(host, tmp_path / "config.yaml", coord)
        run = await host.run_store.create("program", "fake@1")
        rid = run.run_id
        member = await host.pool.create(SessionConfig(name="member", run_id=rid))
        sid = member.id
        await host.affiliation.attach(sid, rid)
        app = FastAPI()
        app.state.api = api
        app.include_router(sessions_routes.router)
        app.include_router(runs_routes.router, prefix="/runs")
        standalone = await host.pool.create(SessionConfig(name="standalone"))
        assert await python_client(api, standalone.id, "direct") == ["direct"]
        with pytest.raises(WorkflowSessionOperationError, match=rid):
            await python_client(api, sid, "denied")
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            allowed = await client.post(
                f"/sessions/{standalone.id}/inject", json={"text": "allowed"}
            )
            assert allowed.status_code == 200 and allowed.json() == {"ok": True}
            assert [await standalone.poll_manual_prompt() for _ in range(3)] == [
                "direct",
                "allowed",
                None,
            ]
            denied = await client.post(f"/sessions/{sid}/inject", json={"text": "denied"})
            assert denied.status_code == 409 and rid in denied.json()["detail"]
            assert await api.run.inject_session(rid, sid, "python") is None
            accepted = await client.post(
                f"/runs/{rid}/sessions/{sid}/inject", json={"prompt": "http"}
            )
            assert accepted.status_code == 202
        assert [await member.poll_manual_prompt() for _ in range(3)] == ["python", "http", None]
    finally:
        await host.shutdown()
        host.run_store.close()
