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

"""CoreAPI boot() 对 Web CLI Hook Server 端口覆盖的集成测试。"""

from __future__ import annotations

import asyncio
import json
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, MagicMock

import pytest

from workflow_controller.api.core_api import boot
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.run_coordinator import RunCoordinator
from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService

if TYPE_CHECKING:
    from pathlib import Path


@pytest.mark.asyncio
async def test_boot_consumes_hook_port_argument(tmp_path: Path, monkeypatch) -> None:
    """boot() 读取调用方传入的 Hook Server 端口。"""
    from workflow_controller.hooks.server import HookServer

    monkeypatch.setattr(
        SessionRunAffiliationService,
        "recover_at_boot",
        AsyncMock(),
    )
    monkeypatch.setattr(RunCoordinator, "recover_at_boot", AsyncMock())
    monkeypatch.setattr(Orchestrator, "shutdown", AsyncMock())
    config = AppConfig(
        project_dir=str(tmp_path),
        runtime="claude_cli",
        hook_server=HookServerConfig(enabled=True, host="127.0.0.1"),
        reviewer=ReviewerConfig(enabled=False),
    )
    monkeypatch.setattr(HookServer, "start", AsyncMock())

    orchestrator, _api = await boot(
        config,
        tmp_path / "workflow-controller-config.yaml",
        settings_dir=tmp_path,
        hook_port=18999,
    )
    try:
        assert orchestrator.effective_hook_server_port == 18999
        assert orchestrator.hook_server_base_url == "http://127.0.0.1:18999"
        assert not hasattr(config.hook_server, "port")

        settings_file = tmp_path / ".claude" / "settings.json"
        data = json.loads(settings_file.read_text(encoding="utf-8"))
        hook = data["hooks"]["Stop"][0]["hooks"][0]
        assert hook["url"] == "http://127.0.0.1:18999/hooks/stop"
    finally:
        await orchestrator.shutdown()


@pytest.mark.asyncio
async def test_boot_rolls_back_started_resources_when_recovery_fails(
    tmp_path: Path, monkeypatch
) -> None:
    """start() 之后的恢复阶段失败必须回滚已启动资源（实例锁、bus、Hook Server）。"""
    from workflow_controller.hooks.server import HookServer

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(HookServer, "start", AsyncMock())
    shutdown = AsyncMock()
    monkeypatch.setattr(Orchestrator, "shutdown", shutdown)
    monkeypatch.setattr(
        SessionRunAffiliationService,
        "recover_at_boot",
        AsyncMock(side_effect=RuntimeError("db recovery failed")),
    )
    config = AppConfig(
        project_dir=str(tmp_path),
        runtime="claude_cli",
        hook_server=HookServerConfig(enabled=True, host="127.0.0.1"),
        reviewer=ReviewerConfig(enabled=False),
    )

    with pytest.raises(RuntimeError, match="db recovery failed"):
        await boot(
            config,
            tmp_path / "workflow-controller-config.yaml",
            settings_dir=tmp_path,
            hook_port=18999,
        )

    shutdown.assert_awaited_once()


async def test_host_orders_recovery_before_sync_assembly(tmp_path, monkeypatch):
    """真实宿主先启动再恢复，关停步骤只接管一次。"""
    from workflow_controller.api import core_api

    monkeypatch.chdir(tmp_path)
    calls = []

    def trace(owner, name, *, asynchronous=False):
        """保留真实调用，标记进入顺序。"""
        original = getattr(owner, name)

        def call(*args, **kwargs):
            calls.append((owner.__name__, name))
            return original(*args, **kwargs)

        async def wait(*args, **kwargs):
            return await call(*args, **kwargs)

        monkeypatch.setattr(owner, name, wait if asynchronous else call)

    trace(Orchestrator, "start", asynchronous=True)
    trace(SessionRunAffiliationService, "recover_at_boot", asynchronous=True)
    trace(RunCoordinator, "__init__")
    trace(RunCoordinator, "recover_at_boot", asynchronous=True)
    trace(Orchestrator, "register_shutdown_step")
    trace(core_api, "create_core_api")
    trace(RunCoordinator, "shutdown", asynchronous=True)
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    orch, api = await boot(config, tmp_path / "config.yaml", settings_dir=tmp_path)
    try:
        assert orch.config_api is api.config
        assert isinstance(
            core_api.create_core_api(orch, tmp_path / "config.yaml", object()), core_api.CoreAPI
        )
    finally:
        await orch.shutdown()
    assert calls == [
        ("Orchestrator", "start"),
        ("SessionRunAffiliationService", "recover_at_boot"),
        ("RunCoordinator", "__init__"),
        ("RunCoordinator", "recover_at_boot"),
        ("Orchestrator", "register_shutdown_step"),
        (core_api.__name__, "create_core_api"),
        (core_api.__name__, "create_core_api"),
        ("RunCoordinator", "shutdown"),
    ]


@pytest.mark.parametrize("stage", ["start", "affiliation", "recovery", "cancel", "api"])
async def test_boot_failure_stops_owned_resources_before_retry(tmp_path, monkeypatch, stage):
    """恢复前后分别失败，确认未返回 API、消费者终止、同目录可立即重试。"""
    from workflow_controller.api import core_api

    monkeypatch.chdir(tmp_path)
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    path = tmp_path / "config.yaml"
    order = []
    shutdown = Orchestrator.shutdown
    close_runs = RunCoordinator.shutdown

    async def stop_host(orch):
        """检查原消费者任务确实退出。"""
        processor = getattr(orch.bus, "_processor")
        await shutdown(orch)
        assert processor.done()
        order.append("host")

    async def stop_runs(coordinator):
        """注册前后都必须恰好释放一次。"""
        await close_runs(coordinator)
        order.append("runs")

    with monkeypatch.context() as patch:
        patch.setattr(Orchestrator, "shutdown", stop_host)
        patch.setattr(RunCoordinator, "shutdown", stop_runs)
        fail = RuntimeError(stage)
        assemble = MagicMock(side_effect=fail)
        patch.setattr(core_api, "create_core_api", assemble)
        if stage == "start":
            patch.setattr(Orchestrator, "_maybe_start_reviewer", AsyncMock(side_effect=fail))
        elif stage == "affiliation":
            patch.setattr(
                SessionRunAffiliationService, "recover_at_boot", AsyncMock(side_effect=fail)
            )
        elif stage in ("recovery", "cancel"):
            if stage == "cancel":
                fail = asyncio.CancelledError()
            patch.setattr(RunCoordinator, "recover_at_boot", AsyncMock(side_effect=fail))
        with pytest.raises(type(fail)) as exc:
            await boot(config, path, settings_dir=tmp_path)
        assert exc.value is fail
        assert assemble.call_count == int(stage == "api")
        assert order == (["host"] if stage in ("start", "affiliation") else ["runs", "host"])

    retry, _ = await boot(config, path, settings_dir=tmp_path)
    await retry.shutdown()


async def test_cancel_during_recovery_waits_for_cleanup(tmp_path, monkeypatch):
    """第二次取消不能使宿主提前返回，清理异常也不能替换原取消。"""
    monkeypatch.chdir(tmp_path)
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    recovering, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    stopped = asyncio.Event()
    shutdown = Orchestrator.shutdown

    async def recover(_):
        """阻塞在注册关停步骤之前。"""
        recovering.set()
        await asyncio.Future()

    async def stop_runs(_):
        """第二次取消到达时仍在清理。"""
        cleaning.set()
        await release.wait()
        raise RuntimeError("cleanup failed")

    async def stop_host(orch):
        """标记真实宿主完成关停。"""
        await shutdown(orch)
        stopped.set()

    monkeypatch.setattr(RunCoordinator, "recover_at_boot", recover)
    monkeypatch.setattr(RunCoordinator, "shutdown", stop_runs)
    monkeypatch.setattr(Orchestrator, "shutdown", stop_host)
    async with asyncio.timeout(5):
        task = asyncio.create_task(boot(config, tmp_path / "config.yaml", settings_dir=tmp_path))
        await recovering.wait()
        task.cancel("first")
        await cleaning.wait()
        task.cancel("second")
        await asyncio.sleep(0)
        release.set()
        with pytest.raises(asyncio.CancelledError, match="first"):
            await task
        assert stopped.is_set()
