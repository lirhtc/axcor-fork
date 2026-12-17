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

"""六条人工输入路径共用的顺序、权限与回执约定。"""

import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from workflow_controller.api.core_api import boot, create_core_api
from workflow_controller.api.http.routes import runs_routes, sessions_routes
from workflow_controller.api.session_api import SessionAPI, WorkflowSessionOperationError
from workflow_controller.config.settings import (
    AppConfig,
    HookServerConfig,
    ReviewerConfig,
    SessionConfig,
)
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.run_coordinator import RunCoordinator
from workflow_controller.core.run_coordinator_helpers import RunRuntime
from workflow_controller.core.runs import (
    MemberResumeDeniedError,
    RunKind,
    RunNotFoundError,
    SessionNotInRunError,
)
from workflow_controller.plugin.registry import _build_plugin_services
from workflow_controller.plugin.run_driver import (
    ControlKind,
    ControlNotification,
    SessionControlApplied,
)
from workflow_controller.session.events import EventType
from workflow_controller.session.session import SessionState


@pytest.fixture
async def orch(tmp_path):
    """非 boot 的真实池、总线及临时数据库。"""
    host = Orchestrator(AppConfig(project_dir=str(tmp_path)))
    yield host
    await host.shutdown()
    host.run_store.close()


@pytest.fixture
async def member(orch, tmp_path, monkeypatch):
    """装配 workflow 成员和在册通知队列，不启动驱动。"""
    coord = RunCoordinator(
        orchestrator=orch,
        run_store=orch.run_store,
        bus=orch.bus,
        driver_factories={},
        affiliation=orch.affiliation,
    )
    api = create_core_api(orch, tmp_path / "config.yaml", coord)
    run = await orch.run_store.create("program", "fake@1")
    session = await orch.pool.create(SessionConfig(name="member", run_id=run.run_id))
    await orch.affiliation.attach(session.id, run.run_id)
    runtime = RunRuntime(run.run_id, run.format, Mock())
    monkeypatch.setitem(getattr(coord, "_runtimes"), run.run_id, runtime)
    monkeypatch.setattr(orch.bus, "emit", AsyncMock())
    return api, coord, session, runtime


@pytest.mark.parametrize("outcome", ["success", "failure", "cancel"])
async def test_waiter_consumes_before_record_finishes(orch, member, outcome):
    """等待者可先消费，留痕失败或取消也不回滚、重投或提早通知。"""
    _, coord, session, rt = member
    await session.inject_feedback("old")
    entered, release, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def record(event):
        """阻塞到测试指定的完成点。"""
        assert event.event_type == EventType.LOG_MANUAL
        assert event.data == {"session_id": session.id, "prompt": "new"}
        entered.set()
        await release.wait()
        if outcome == "failure":
            raise OSError("record")
        return object()

    async def consume():
        """先让真实等待者就绪。"""
        waiting.set()
        return await session.await_manual_prompt()

    orch.bus.emit.side_effect = record
    async with asyncio.timeout(3):
        waiter = asyncio.create_task(consume())
        await waiting.wait()
        write = asyncio.create_task(coord.inject_run_session(rt.run_id, session.id, "new"))
        await entered.wait()
        assert await waiter == "new"
        assert await session.poll_feedback_prompt() is None
        assert not write.done() and not rt.notifications
        if outcome == "cancel":
            write.cancel()
        release.set()
        if outcome == "success":
            assert await write is None
            assert list(rt.notifications) == [SessionControlApplied(session.id, "inject")]
        else:
            with pytest.raises(OSError if outcome == "failure" else asyncio.CancelledError):
                await write
            assert not rt.notifications
    assert await session.poll_manual_prompt() is None
    orch.bus.emit.assert_awaited_once()


async def test_queue_failure_and_missing_session(orch, monkeypatch):
    """池未命中正常返回仍留痕，池异常则不尝试留痕。"""
    emit = AsyncMock(return_value=object())
    monkeypatch.setattr(orch.bus, "emit", emit)
    assert await SessionAPI(orch).inject_prompt("absent", "ignored") is None
    emit.assert_awaited_once()
    emit.reset_mock()
    enqueue = AsyncMock(side_effect=OSError("queue"))
    monkeypatch.setattr(orch.pool, "inject_prompt", enqueue)
    with pytest.raises(OSError, match="queue"):
        await orch.inject_prompt("absent", "error")
    enqueue.assert_awaited_once()
    emit.assert_not_awaited()


async def test_direct_policy_is_lazy_and_allows_orphan():
    """最小替身构造不取依赖，失效归属按原规则放行。"""
    host = SimpleNamespace()
    api = SessionAPI(host, config_path=None)
    host.affiliation = SimpleNamespace(resolve=lambda sid: SimpleNamespace(run_id="gone"))
    host.run_store = SimpleNamespace(get=AsyncMock(side_effect=RunNotFoundError))
    host.inject_prompt = AsyncMock()
    await api.inject_prompt("s", "ok")
    host.inject_prompt.assert_awaited_once_with("s", "ok")


async def test_direct_and_run_routes_and_plugin(orch, member, monkeypatch):
    """同一 workflow 成员，直写拒绝，插件可写，Run 写入另有回执。"""
    api, _, session, rt = member
    app = FastAPI()
    app.state.api = api
    app.include_router(sessions_routes.router)
    app.include_router(runs_routes.router, prefix="/runs")
    sid, rid = session.id, rt.run_id
    with pytest.raises(WorkflowSessionOperationError, match=rid):
        await api.session.inject_prompt(sid, "no")
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for op in ("inject", "send"):
            response = await client.post(f"/sessions/{sid}/{op}", json={"text": "no"})
            assert response.status_code == 409 and rid in response.json()["detail"]
        loop_thread = threading.get_ident()
        restores = []
        monkeypatch.setattr(
            orch, "restore_session_from_store", lambda sid: restores.append(threading.get_ident())
        )
        response = await client.post("/sessions/missing/send", json={"text": "no"})
        assert response.status_code == 400
        assert len(restores) == 1 and restores[0] != loop_thread
        url = f"/runs/{rid}/sessions/{sid}/inject"
        for bad in (url.replace(rid, "missing"), url.replace(sid, "missing")):
            assert (await client.post(bad, json={"prompt": "no"})).status_code == 404
        assert (await client.post(url, json={})).status_code == 422
        assert not rt.notifications and await session.poll_manual_prompt() is None
        orch.bus.emit.assert_not_awaited()

        await _build_plugin_services(orch).inject_prompt(sid, "plugin")
        assert not rt.notifications and await session.poll_manual_prompt() == "plugin"
        assert (await client.post(url, json={"prompt": "run"})).status_code == 202
    assert list(rt.notifications) == [SessionControlApplied(sid, "inject")]
    assert await session.poll_manual_prompt() == "run"
    assert await session.poll_manual_prompt() is None
    assert [call.args[0].data["prompt"] for call in orch.bus.emit.await_args_list] == [
        "plugin",
        "run",
    ]


@pytest.mark.parametrize(
    "error", [MemberResumeDeniedError, ValueError, RunNotFoundError, SessionNotInRunError, OSError]
)
async def test_run_send_only_suppresses_resume_races(orch, member, monkeypatch, error):
    """即使独立发送锁被占，成员发送仍可写，只有指定竞态返回 False。"""
    _, coord, session, rt = member
    monkeypatch.setattr(orch, "is_resumable", lambda sid: True)
    monkeypatch.setattr(coord, "resume_run_session", AsyncMock(side_effect=error))
    async with asyncio.timeout(3), session.manual_prompt_guard():
        if error is OSError:
            with pytest.raises(OSError):
                await coord.send_run_session(rt.run_id, session.id, "once")
        else:
            assert await coord.send_run_session(rt.run_id, session.id, "once") is False
    coord.resume_run_session.assert_awaited_once()
    assert await session.poll_manual_prompt() == "once"
    assert await session.poll_manual_prompt() is None
    orch.bus.emit.assert_awaited_once()
    assert list(rt.notifications) == [SessionControlApplied(session.id, "inject")]


async def test_run_send_skips_resume(orch, member, monkeypatch):
    """禁用恢复或无资格只注入。"""
    _, coord, session, rt = member
    resume = AsyncMock()
    monkeypatch.setattr(coord, "resume_run_session", resume)
    for allowed in (False, True):
        monkeypatch.setattr(orch, "is_resumable", lambda sid, allowed=allowed: not allowed)
        assert (
            await coord.send_run_session(rt.run_id, session.id, "once", allow_resume=allowed)
            is False
        )
        assert await session.poll_manual_prompt() == "once"
    resume.assert_not_awaited()
    assert list(rt.notifications) == [SessionControlApplied(session.id, "inject")] * 2
    assert orch.bus.emit.await_count == 2


async def test_steer_distinguishes_members(orch, member):
    """工作流转向仅通知，容器转向只写运行成员。"""
    _, coord, session, rt = member
    session.state = SessionState.RUNNING
    await coord.steer_run(rt.run_id, "driver")
    assert list(rt.notifications) == [
        ControlNotification(kind=ControlKind.STEERED, payload={"message": "driver"})
    ]
    assert await session.poll_manual_prompt() is None
    orch.bus.emit.assert_not_awaited()
    run = await orch.run_store.create("", "", kind=RunKind.CONTAINER)
    members = []
    for name in ("first", "idle", "last"):
        item = await orch.pool.create(SessionConfig(name=name, run_id=run.run_id))
        await orch.affiliation.attach(item.id, run.run_id)
        if name != "idle":
            item.state = SessionState.RUNNING
        members.append(item)
    orch.bus.emit.reset_mock()
    orch.bus.emit.side_effect = OSError("record")
    await coord.steer_run(run.run_id, "broadcast")
    assert [await item.poll_manual_prompt() for item in members] == ["broadcast", None, "broadcast"]
    order = await coord.list_run_session_ids(run.run_id)
    assert [call.args[0].session_id for call in orch.bus.emit.await_args_list] == [
        sid for sid in order if sid != members[1].id
    ]


async def test_send_serializes_until_resume_and_releases_on_cancel(orch, monkeypatch):
    """首个请求恢复时取消，后继持锁写入，恢复失败不重复写。"""
    session = await orch.pool.create(SessionConfig(name="idle"))
    api = SessionAPI(orch)
    resuming, second_started = asyncio.Event(), asyncio.Event()

    async def resume(sid):
        """首个恢复等待取消，第二个恢复抛出异常。"""
        if resuming.is_set():
            raise OSError("resume")
        resuming.set()
        await asyncio.Event().wait()

    async def second():
        """让第二个请求走到会话锁。"""
        second_started.set()
        await api.send_message(session.id, "second")

    monkeypatch.setattr(orch, "resume_session", resume)
    monkeypatch.setattr(orch.affiliation, "resolve", lambda sid: None)
    monkeypatch.setattr(orch.bus, "emit", AsyncMock())
    async with asyncio.timeout(3):
        first = asyncio.create_task(api.send_message(session.id, "first"))
        await resuming.wait()
        following = asyncio.create_task(second())
        await second_started.wait()
        assert await session.poll_manual_prompt() == "first"
        assert await session.poll_manual_prompt() is None
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(OSError, match="resume"):
            await following
    assert await session.poll_manual_prompt() == "second"
    assert await session.poll_manual_prompt() is None
    assert orch.bus.emit.await_count == 2


async def test_boot_and_sync_hosts_keep_separate_pools(tmp_path, monkeypatch, orch):
    """恢复被取消后可原地再启动，两个装配实例互不串写。"""
    root = tmp_path / "boot"
    root.mkdir()
    monkeypatch.chdir(root)
    config = AppConfig(
        project_dir=str(root),
        hook_server=HookServerConfig(enabled=False),
        reviewer=ReviewerConfig(enabled=False),
    )
    path = root / "config.yaml"
    with monkeypatch.context() as patch:
        patch.setattr(
            RunCoordinator, "recover_at_boot", AsyncMock(side_effect=asyncio.CancelledError)
        )
        with pytest.raises(asyncio.CancelledError):
            await boot(config, path, settings_dir=root)
    other, api = await boot(config, path, settings_dir=root)
    try:
        first = await orch.pool.create(SessionConfig(name="first"))
        second = await other.pool.create(SessionConfig(name="second"))
        await api.session.inject_prompt(second.id, "boot")
        await SessionAPI(orch).inject_prompt(first.id, "sync")
        assert await first.poll_manual_prompt() == "sync"
        assert await second.poll_manual_prompt() == "boot"
    finally:
        await other.shutdown()
        other.run_store.close()
