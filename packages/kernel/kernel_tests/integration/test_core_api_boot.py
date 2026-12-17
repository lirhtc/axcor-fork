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
import fcntl
import json
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, MagicMock

import pytest

from workflow_controller.api.core_api import boot
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.run_coordinator import RunCoordinator
from workflow_controller.core.runs import RunKind, RunStatus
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


@pytest.mark.parametrize("stage", ["affiliation", "recovery", "cancel", "api"])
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
        if stage == "affiliation":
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
        assert order == (["host"] if stage == "affiliation" else ["runs", "host"])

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


@pytest.mark.parametrize("stage", ["start", "affiliation", "recovery", "api", "shutdown"])
async def test_start_failure_preserves_terminal_sessions_on_retry(tmp_path, monkeypatch, stage):
    """启动中断不能把历史终态变成可恢复的暂停，也不能阻止容器收尾。"""
    monkeypatch.chdir(tmp_path)
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    host = Orchestrator(config)
    run = await host.run_store.create("group", "", kind=RunKind.CONTAINER)
    for state, reason in (("completed", "evaluator_complete"), ("failed", "error")):
        await host.event_router.store_session(
            state,
            name=state,
            config_json=SessionConfig(name=state, run_id=run.run_id).model_dump_json(),
            state=state,
            loop_status="no",
            stop_reason=reason,
            last_stop_reason=reason,
            created_at="2026-01-01",
            last_activity="2026-01-02",
        )
        await host.run_store.attach_session(run.run_id, state)
    host.run_store.close()

    def history():
        """用独立连接核对整行。"""
        with closing(sqlite3.connect(host.event_router.db_path)) as conn:
            return conn.execute("SELECT * FROM sessions ORDER BY id").fetchall()

    before = history()
    path = tmp_path / "config.yaml"
    if stage == "shutdown":
        running, _ = await boot(config, path, settings_dir=tmp_path)
        await running.shutdown()
    else:
        from workflow_controller.api import core_api

        with monkeypatch.context() as patch:
            target, method = {
                "start": (Orchestrator, "_maybe_start_reviewer"),
                "affiliation": (SessionRunAffiliationService, "recover_at_boot"),
                "recovery": (RunCoordinator, "recover_at_boot"),
                "api": (core_api, "create_core_api"),
            }[stage]
            fail = MagicMock if stage == "api" else AsyncMock
            patch.setattr(target, method, fail(side_effect=RuntimeError("startup")))
            with pytest.raises(RuntimeError, match="startup"):
                await boot(config, path, settings_dir=tmp_path)
    assert history() == before
    retry, _ = await boot(config, path, settings_dir=tmp_path)
    try:
        for sid in ("completed", "failed"):
            assert retry.pool.get(sid) is not None
            assert retry.is_terminal(sid)
            assert not retry.is_resumable(sid)
        assert (await retry.run_store.get(run.run_id)).status == RunStatus.COMPLETED
    finally:
        await retry.shutdown()
        retry.run_store.close()


@pytest.mark.parametrize("failure", ["cancel", "register"])
async def test_start_rollback_releases_services_despite_cleanup_errors(
    tmp_path, monkeypatch, failure
):
    """Hook 启动双取消或注册异常时，清理按序执行一次，最后释放锁。"""
    from workflow_controller.core.reviewer import HookDecisionEmitter, ReviewerInterceptor
    from workflow_controller.hooks.server import HookServer
    from workflow_controller.plugin.base import PluginConfig

    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=True),
        reviewer=ReviewerConfig(enabled=False),
    )
    orch = Orchestrator(config)
    plugin = MagicMock()
    cfg = PluginConfig(name="probe", version="1", enabled=True)
    monkeypatch.setattr(
        orch.plugin_registry, "discover", lambda: [(cfg, tmp_path, lambda *_: plugin)]
    )
    entering, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    steps = []
    error = RuntimeError("register")
    reviewer = AsyncMock()

    async def start_hook(_):
        """精确停在 Hook 启动中。"""
        entering.set()
        if failure == "cancel":
            await asyncio.Future()

    async def stop_hook(_):
        """让第二次取消发生在 Hook 清理中。"""
        steps.append("hook")
        cleaning.set()
        await release.wait()
        raise OSError("hook cleanup")

    async def start_reviewer():
        """使用可验证停止次数的 Reviewer。"""
        setattr(orch, "_reviewer", reviewer)

    async def stop_emitter(_):
        """第一步清理失败，后续资源仍须释放。"""
        steps.append("emitter")
        raise RuntimeError("emitter cleanup")

    monkeypatch.setattr(HookServer, "start", start_hook)
    monkeypatch.setattr(HookServer, "stop_server", stop_hook)
    monkeypatch.setattr(orch, "_refresh_runtime_hooks", MagicMock())
    monkeypatch.setattr(orch, "_maybe_start_reviewer", start_reviewer)
    monkeypatch.setattr(ReviewerInterceptor, "register", MagicMock(side_effect=error))
    monkeypatch.setattr(HookDecisionEmitter, "shutdown", stop_emitter)
    reviewer.stop.side_effect = lambda: steps.append("reviewer")
    plugin.uninstall.side_effect = lambda: steps.append("plugin")
    async with asyncio.timeout(5):
        task = asyncio.create_task(orch.start())
        await entering.wait()
        processor = getattr(orch.bus, "_processor")
        assert orch.plugin_registry.plugins == [plugin]
        if failure == "cancel":
            task.cancel("first")
            await cleaning.wait()
            task.cancel("second")
            await asyncio.sleep(0)
            release.set()
            assert not task.done()
            with pytest.raises(asyncio.CancelledError, match="first"):
                await task
            assert steps == ["hook", "plugin"]
        else:
            release.set()
            with pytest.raises(RuntimeError) as exc:
                await task
            assert exc.value is error
            assert steps == ["emitter", "reviewer", "hook", "plugin"]
    assert getattr(orch, "_hook_decision_emitter") is None
    assert getattr(orch, "_reviewer_interceptor") is None
    assert orch.reviewer is None and not orch.hook_server_active
    assert not orch.plugin_registry.plugins
    assert processor.done() and getattr(orch.bus, "_processor") is None
    assert getattr(orch, "_instance_lock_fd") is None
    with (tmp_path / ".workflow-controller" / "controller.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


@pytest.mark.parametrize("reason", ["evaluator_complete", "error", "user_pause"])
async def test_shutdown_after_resume_preserves_result_or_stops_active(
    tmp_path, monkeypatch, reason
):
    """本进程恢复后自然完成、驱动异常和关停时仍活动的会话分别落库。"""
    from workflow_controller.config.settings import LoopConfig
    from workflow_controller.session.events import Event, EventType

    monkeypatch.chdir(tmp_path)
    config = AppConfig(
        project_dir=str(tmp_path),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    path = tmp_path / "config.yaml"
    host, _ = await boot(config, path, settings_dir=tmp_path)
    session = await host.pool.create(
        SessionConfig(
            name="worker",
            cwd=str(tmp_path),
            initial_prompt="work",
            loop=LoopConfig(evaluator="always_complete", question_detect=False),
        )
    )
    started, exited = asyncio.Event(), asyncio.Event()

    async def query(*args, **kwargs):
        """保留真实 Session.query 的驱动错误映射。"""
        try:
            started.set()
            if reason == "error":
                raise ValueError("driver failed")
            if reason == "user_pause":
                await asyncio.Future()
            yield Event.create(
                session_id=session.id, iteration=1, event_type=EventType.ITERATION_END, data={}
            )
        finally:
            exited.set()

    driver = MagicMock(query=query)
    driver.prepare_model_and_env.return_value = ("", {})
    monkeypatch.setattr(session, "_create_driver_for_query", lambda _: driver)
    try:
        await host.resume_session(session.id)
        await asyncio.wait_for(started.wait(), 5)
        if reason != "user_pause":
            assert await host.wait_session_done(session.id, wait_timeout=5)
    finally:
        await host.shutdown()
    assert exited.is_set()
    assert not host.has_running_runtime(session.id)
    row = host.event_router.get_session_sync(session.id)
    assert (row["loop_status"], row["stop_reason"]) == ("no", reason)
    if reason == "user_pause":
        assert row["state"] == "stopped"
    retry, _ = await boot(config, path, settings_dir=tmp_path)
    try:
        assert retry.is_terminal(session.id) == (reason != "user_pause")
        assert retry.is_resumable(session.id) == (reason == "user_pause")
    finally:
        await retry.shutdown()


@pytest.mark.parametrize("failure", ["closing", "context", "assembly"])
@pytest.mark.parametrize("state,reason", [("completed", "evaluator_complete"), ("failed", "error")])
async def test_rejected_activation_preserves_history(tmp_path, monkeypatch, failure, state, reason):
    """锁外准备后拒绝激活，不应写回归一为 idle 的历史行。"""
    host = Orchestrator(
        AppConfig(
            project_dir=str(tmp_path),
            hook_server=HookServerConfig(enabled=False),
            reviewer=ReviewerConfig(enabled=False),
        )
    )
    await host.event_router.store_session(
        state,
        name=state,
        config_json=SessionConfig(name=state, cwd=str(tmp_path)).model_dump_json(),
        state=state,
        loop_status="no",
        stop_reason=reason,
        last_stop_reason=reason,
        created_at="2026-01-01",
        last_activity="2026-01-02",
    )

    def history():
        """独立读连接检查数据库的每一列。"""
        with closing(sqlite3.connect(host.event_router.db_path)) as conn:
            return conn.execute("SELECT * FROM sessions").fetchall()

    before = history()
    await host.start()
    session = host.pool.get(state)
    persist = AsyncMock(wraps=host.pool._persist_session)
    monkeypatch.setattr(host.pool, "_persist_session", persist)

    async def prepare(*args):
        """在准备和提交之间使执行上下文失效或开始关停。"""
        if failure == "closing":
            await host._runtime.shutdown(host._runtime_lock, 1)
        elif failure == "context":
            session.native_session_id = "changed"

    monkeypatch.setattr(session, "prepare_execution", prepare)
    monkeypatch.setattr(
        host, "_ensure_session_reviewer", AsyncMock(side_effect=RuntimeError("assembly"))
    )
    try:
        if failure == "closing":
            await host.resume_session(state)
        elif failure == "assembly":
            with pytest.raises(RuntimeError, match="assembly"):
                await host.resume_session(state)
        else:
            with pytest.raises(ValueError, match="context changed"):
                await host.resume_session(state)
            assert session.native_session_id == "changed"
        assert not host.has_running_runtime(state)
    finally:
        await host.shutdown()
    assert history() == before
    if failure != "assembly":
        persist.assert_not_awaited()
        assert session.generation == 0
    assert not session.activated
