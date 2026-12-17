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

"""单会话的互斥、归属与资源回收。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from workflow_controller.config.settings import AppConfig, ReviewerConfig, SessionConfig
from workflow_controller.core.orchestrator import Orchestrator
from workflow_controller.core.runs import RunNotFoundError

from ._runtime_helpers import BlockingLoop


async def test_activation_and_explicit_attachment_share_lock(tmp_path, monkeypatch):
    """同一会话并发激活只有一条记录，挂靠与回执均在登记后、解锁前。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    session = await host.pool.create(
        SessionConfig(name="member", run_id="explicit", cwd=str(tmp_path))
    )
    order = []
    attached, release = asyncio.Event(), asyncio.Event()
    monkeypatch.setattr(host, "_new_loop", lambda _: BlockingLoop())

    async def attach(member):
        """用挂靠阻塞点重叠两个调用。"""
        order.append(("attach", host.has_running_runtime(member.id), host._runtime_lock.locked()))
        attached.set()
        await release.wait()

    async def receipt(member):
        """记录回执时的注册锁。"""
        order.append(("receipt", host.has_running_runtime(member.id), host._runtime_lock.locked()))

    host.register_post_attach_hook(attach)
    monkeypatch.setattr(host, "_emit_activation_receipt", receipt)
    async with asyncio.timeout(5):
        first = asyncio.create_task(host.resume_session(session.id))
        await attached.wait()
        second = asyncio.create_task(host.resume_session(session.id))
        await asyncio.sleep(0)
        release.set()
        await asyncio.gather(first, second)
        assert order == [("attach", True, True), ("receipt", True, True)]
        await host.stop_session(session.id)
        assert not host.has_running_runtime(session.id)


async def test_stop_invalidates_resume_preparation(tmp_path, monkeypatch):
    """恢复在准备驱动时被停止，不能在停止之后拉起旧请求。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    session = await host.pool.create(SessionConfig(name="worker", cwd=str(tmp_path)))
    entered, release = asyncio.Event(), asyncio.Event()

    async def prepare(*_):
        """暂停在注册锁外。"""
        entered.set()
        await release.wait()

    monkeypatch.setattr(session, "prepare_execution", prepare)
    monkeypatch.setattr(host, "_new_loop", lambda _: BlockingLoop())
    async with asyncio.timeout(5):
        resume = asyncio.create_task(host.resume_session(session.id))
        await entered.wait()
        await host.stop_session(session.id)
        release.set()
        await resume
        assert session.stop_requested and session.loop_status == "no"
        assert not host.has_running_runtime(session.id)
        await host.resume_session(session.id)
        assert host.has_running_runtime(session.id)
        await host.stop_session(session.id)


async def test_cancelled_attach_drains_and_discards_on_second_cancel(tmp_path, monkeypatch):
    """登记后挂靠被取消，第二次取消不能中断本轮收尾。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    entered, closing, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen = []

    async def attach(session):
        """挂靠时已能看到任务。"""
        seen.append(session.id)
        entered.set()
        await asyncio.Future()

    async def close(sid):
        """收尾遇到第二次取消。"""
        closing.set()
        await release.wait()

    monkeypatch.setattr(host, "_new_loop", lambda _: BlockingLoop())
    monkeypatch.setattr(host, "_close_file_change_contexts", close)
    host.register_post_attach_hook(attach)
    async with asyncio.timeout(5):
        task = asyncio.create_task(
            host.start_session_with_config(SessionConfig(name="worker", cwd=str(tmp_path)))
        )
        await entered.wait()
        task.cancel("first")
        await closing.wait()
        task.cancel("second")
        release.set()
        with pytest.raises(asyncio.CancelledError, match="first"):
            await task
        (sid,) = seen
        assert not host.has_running_runtime(sid)
        assert host.pool.get(sid) is None
        assert host.affiliation.resolve(sid) is None
        assert host.event_router.get_session_sync(sid) is None


async def test_failed_resume_releases_reviewer_and_keeps_pause(tmp_path, monkeypatch):
    """已经写入恢复状态但循环接管失败，允许原会话再次恢复。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    session = await host.pool.create(SessionConfig(name="worker", cwd=str(tmp_path)))
    await host.pause_session(session.id)
    reviewer = AsyncMock()

    async def install(target):
        """记录部分装配的资源。"""
        host._session_reviewers[target.id] = reviewer

    loop = BlockingLoop()
    monkeypatch.setattr(loop, "take_over", AsyncMock(side_effect=ValueError("take over")))
    with monkeypatch.context() as patch:
        patch.setattr(host, "_ensure_session_reviewer", install)
        patch.setattr(host, "_new_loop", lambda _: loop)
        with pytest.raises(ValueError, match="take over"):
            await host.resume_session(session.id)
    reviewer.stop.assert_awaited_once()
    assert not host._session_reviewers
    assert not host.has_running_runtime(session.id)
    assert host.is_resumable(session.id)
    assert host.event_router.get_session_sync(session.id)["stop_reason"] == "user_pause"
    monkeypatch.setattr(host, "_new_loop", lambda _: BlockingLoop())
    await host.resume_session(session.id)
    assert host.has_running_runtime(session.id)
    await host.stop_session(session.id)


async def test_delete_waits_for_exit_before_artifacts_and_pool(tmp_path, monkeypatch):
    """排空超时时不清文件，退出后重试按原顺序清理。"""
    from workflow_controller.api.session_api import SessionAPI
    from workflow_controller.core import orchestrator

    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    api = SessionAPI(host)
    artifact = tmp_path / "stage.md"
    artifact.write_text("test", encoding="utf-8")
    release = asyncio.Event()
    loop = BlockingLoop()
    monkeypatch.setattr(loop, "run", release.wait)
    monkeypatch.setattr(host, "_new_loop", lambda _: loop)
    monkeypatch.setattr(orchestrator, "SESSION_DRAIN_TIMEOUT_S", 0.01)
    session = await host.start_session_with_config(
        SessionConfig(
            name="worker", cwd=str(tmp_path), stages=[{"name": "stage", "artifact": "stage.md"}]
        )
    )
    sid = session.id
    task = host._loop_tasks[sid]
    with pytest.raises(RuntimeError, match="did not drain"):
        await api.delete(sid)
    assert artifact.exists() and host.pool.get(sid) is session and not task.done()
    release.set()
    await asyncio.wait_for(task, 2)
    order = []
    emit = host.bus.emit

    async def observe(event):
        """通知发生在归属回收后，且其落库内容也须删除。"""
        if event.event_type == "session_delete":
            order.append((artifact.exists(), host.pool.get(sid), host.affiliation.resolve(sid)))
        return await emit(event)

    monkeypatch.setattr(host.bus, "emit", observe)
    assert await api.delete(sid) == {"ok": True, "deleted_session_ids": [sid]}
    assert order == [(False, None, None)]
    assert host.event_router.get_session_sync(sid) is None
    assert await host.event_router.get_events(sid) == []


@pytest.mark.parametrize("stage", ["create", "record"])
async def test_cancel_before_activation_reclaims_created_session(tmp_path, monkeypatch, stage):
    """归属已提交、启动事件尚未写完时取消，回收池行、归属和隐式 Run。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    created = host.affiliation.on_session_created
    entered = asyncio.Event()
    seen = []

    async def on_created(session, config, **kwargs):
        """把取消窗口固定在真实隐式归属已提交之后。"""
        result = await created(session, config, **kwargs)
        seen.append((session.id, session.run_id))
        if stage == "create":
            entered.set()
            await asyncio.Future()
        return result

    async def record(event):
        """保持启动记录写入未完成。"""
        entered.set()
        await asyncio.Future()

    monkeypatch.setattr(host.affiliation, "on_session_created", on_created)
    monkeypatch.setattr(host.event_router, "store", record)
    async with asyncio.timeout(5):
        task = asyncio.create_task(
            host.start_session_with_config(SessionConfig(name="worker", cwd=str(tmp_path)))
        )
        await entered.wait()
        task.cancel("start")
        with pytest.raises(asyncio.CancelledError, match="start"):
            await task
    ((sid, run_id),) = seen
    assert host.pool.get(sid) is None and host.affiliation.resolve(sid) is None
    assert host.event_router.get_session_sync(sid) is None
    with pytest.raises(RunNotFoundError):
        await host.run_store.get(run_id)


@pytest.mark.parametrize("first", ["delete", "cancel", "pause", "stop", "send", "success"])
async def test_concurrent_delete_owns_its_drain(tmp_path, monkeypatch, first):
    """两个入口在排空窗口交错时，只有删除者处理自己的排空结果。"""
    from workflow_controller.api.session_api import SessionAPI
    from workflow_controller.core import orchestrator

    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    api = SessionAPI(host)
    artifact = tmp_path / "stage.md"
    artifact.write_text("keep", encoding="utf-8")
    entered, proceed, exit_loop = asyncio.Event(), asyncio.Event(), asyncio.Event()
    loop = BlockingLoop()
    monkeypatch.setattr(loop, "run", exit_loop.wait)
    monkeypatch.setattr(host, "_new_loop", lambda _: loop)
    monkeypatch.setattr(orchestrator, "SESSION_DRAIN_TIMEOUT_S", 0.02)
    session = await host.start_session_with_config(
        SessionConfig(
            name="worker", cwd=str(tmp_path), stages=[{"name": "stage", "artifact": "stage.md"}]
        )
    )
    sid = session.id
    runtime = host._loop_tasks[sid]
    original = host.deactivate_session
    notify = AsyncMock(wraps=host.bus.emit)
    reclaim = AsyncMock(wraps=host.reclaim_deleted_session_affiliation)
    monkeypatch.setattr(host.bus, "emit", notify)
    monkeypatch.setattr(host, "reclaim_deleted_session_affiliation", reclaim)

    async def drain(*args, **kwargs):
        """保持第一个操作持有控制锁，直到第二个删除进入。"""
        entered.set()
        await proceed.wait()
        return await original(*args, **kwargs)

    monkeypatch.setattr(host, "deactivate_session", drain)
    other = SessionAPI(host)
    authorized = asyncio.Event()
    check = other._assert_session_writable

    async def checked(key):
        """第二个入口完成真实权限检查后，同步尝试占有删除权。"""
        await check(key)
        authorized.set()

    monkeypatch.setattr(other, "_assert_session_writable", checked)
    operation = {
        "pause": host.pause_session,
        "stop": api.stop,
        "send": lambda key: api.send_message(key, "blocked"),
    }.get(first, api.delete)
    async with asyncio.timeout(5):
        pending = asyncio.create_task(operation(sid))
        await entered.wait()
        competing = asyncio.create_task(other.delete(sid))
        await authorized.wait()
        if first == "success":
            exit_loop.set()
        if first == "cancel":
            pending.cancel("cancel deletion")
        proceed.set()
        result, conflict = await asyncio.gather(pending, competing, return_exceptions=True)
        if first == "pause":
            assert result is False
        elif first == "stop":
            assert result is None
        elif first == "send":
            assert isinstance(result, RuntimeError) and "prompt was not delivered" in str(result)
            assert await session.poll_manual_prompt() is None
        elif first == "success":
            assert result == {"ok": True, "deleted_session_ids": [sid]}
        elif first == "cancel":
            assert isinstance(result, asyncio.CancelledError)
        else:
            assert isinstance(result, RuntimeError) and "did not drain" in str(result)
        assert isinstance(conflict, RuntimeError)
        if first != "success":
            assert not runtime.done() and artifact.exists()
            assert host.pool.get(sid) is session and host.affiliation.resolve(sid) is not None
            reclaim.assert_not_awaited()
            exit_loop.set()
            await runtime
            await api.delete(sid)
        assert not artifact.exists() and host.pool.get(sid) is None
        reclaim.assert_awaited_once_with(sid)
        assert (
            sum(call.args[0].event_type == "session_delete" for call in notify.await_args_list) == 1
        )


@pytest.mark.parametrize("operation", ["play_session", "resume_session"])
@pytest.mark.parametrize("failure", ["assembly", "takeover", "attach"])
async def test_first_activation_failure_restores_created_session(
    tmp_path, monkeypatch, operation, failure
):
    """首次激活前 loop_status 已是 yes，接管失败后内存与持久状态均回到原值。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    session = await host.pool.create(SessionConfig(name="worker", cwd=str(tmp_path)))
    sid = session.id
    before = host.event_router.get_session_sync(sid)
    loop = BlockingLoop()
    error = AsyncMock(side_effect=ValueError(failure))
    monkeypatch.setattr(host, "_new_loop", lambda _: loop)
    with monkeypatch.context() as patch:
        target, method = {
            "assembly": (host, "_ensure_session_reviewer"),
            "takeover": (loop, "take_over"),
            "attach": (host, "_post_attach_hook"),
        }[failure]
        patch.setattr(target, method, error)
        with pytest.raises(ValueError, match=failure):
            await getattr(host, operation)(sid)
    assert session.state.value == "idle" and session.loop_status == "yes"
    assert not session.resume_next and not session.stop_requested
    assert host.event_router.get_session_sync(sid) == before
    assert not host._loops and not host._loop_tasks
    monkeypatch.setattr(host, "_new_loop", lambda _: BlockingLoop())
    await host.resume_session(sid)
    assert host.has_running_runtime(sid)
    await host.stop_session(sid)


async def test_failed_fresh_activation_keeps_previous_segment(tmp_path, monkeypatch):
    """重启装配失败不能丢失原来会话的重试、阶段和模型信息。"""
    host = Orchestrator(
        AppConfig(project_dir=str(tmp_path), reviewer=ReviewerConfig(enabled=False))
    )
    session = await host.pool.create(SessionConfig(name="worker", cwd=str(tmp_path)))
    session.native_session_id = "prior"
    session.retry_count = 3
    session.retry_scheduled_at = 42
    session.pending_stage_review = {"check": 1}
    session.last_worker_text = "work"
    session.stages_complete = True
    await host.stop_session(session.id)
    before = host.event_router.get_session_sync(session.id)
    from workflow_controller.driver.protocol import SubscriptionBinding

    new_binding = SubscriptionBinding(tmp_path / "subscription")
    monkeypatch.setattr(
        host, "_validate_session_provider_bindings", AsyncMock(return_value=new_binding)
    )
    monkeypatch.setattr(session, "prepare_execution", AsyncMock())

    async def fail(target):
        """先确认确实应用了新订阅配置，再中断装配。"""
        assert target.config.runtime == "codex_cli"
        assert target.config.codex_subscription_home == str(new_binding.home)
        raise ValueError("failed")

    monkeypatch.setattr(host, "_ensure_session_reviewer", fail)
    with pytest.raises(ValueError, match="failed"):
        await host.restart_session(session.id)
    assert (session.retry_count, session.retry_scheduled_at) == (3, 42)
    assert session.native_session_id == "prior" and session.stages_complete
    assert session.pending_stage_review == {"check": 1} and session.last_worker_text == "work"
    assert host.event_router.get_session_sync(session.id) == before
