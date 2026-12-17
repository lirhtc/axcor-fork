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

from workflow_controller.config.settings import AppConfig, ReviewerConfig, SessionConfig
from workflow_controller.core.orchestrator import Orchestrator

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
