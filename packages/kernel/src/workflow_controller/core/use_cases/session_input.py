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

"""独立会话的直写策略与输入用例。"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING

from workflow_controller.core.runs import RunKind, RunNotFoundError
from workflow_controller.session.roster import SessionLookup

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

    from workflow_controller.core.orchestrator import Orchestrator
    from workflow_controller.core.runs import RunRecord
    from workflow_controller.core.session_run_affiliation import SessionRunAffiliation


class DirectWriteDeniedError(Exception):
    """目标是仍在账的工作流成员。"""

    def __init__(self, session_id: str, run_id: str) -> None:
        super().__init__(session_id, run_id)
        self.session_id = session_id
        self.run_id = run_id


@dataclass(frozen=True)
class DirectWritePolicy:
    """仅拒绝有明确工作流归属的会话直写。"""

    resolve: Callable[[str], SessionRunAffiliation | None]
    get_run: Callable[[str], Awaitable[RunRecord]]

    async def check(self, session_id: str) -> None:
        """归属缺失或 Run 已删除时沿用直写路径。"""
        aff = self.resolve(session_id)
        if aff is None:
            return
        try:
            run = await self.get_run(aff.run_id)
        except RunNotFoundError:
            return
        if run.kind == RunKind.WORKFLOW:
            raise DirectWriteDeniedError(session_id, aff.run_id)


@dataclass(frozen=True)
class InjectPrompt:
    """独立会话的单次注入，不切换运行状态。"""

    policy: DirectWritePolicy
    write: Callable[[str, str], Awaitable[None]]

    async def __call__(self, session_id: str, text: str) -> None:
        """先校验归属，再委托宿主写入。"""
        await self.policy.check(session_id)
        await self.write(session_id, text)


@dataclass(frozen=True)
class SendMessage:
    """独立会话的发送编排，Run 成员另有恢复条件。"""

    policy: DirectWritePolicy
    sessions: SessionLookup
    restore: Callable[[str], bool]
    has_runtime: Callable[[str], bool]
    pause: Callable[[str], Awaitable[bool]]
    write: Callable[[str, str], Awaitable[None]]
    resume: Callable[[str], Awaitable[None]]

    async def __call__(self, session_id: str, text: str) -> bool:
        """在会话锁内完成排空、写入和按需恢复，返回是否恢复。"""
        await self.policy.check(session_id)
        session = self.sessions.get(session_id)
        if session is None:
            # 同步 SQLite 读不上事件循环：经 Orchestrator 缝隙走线程池
            await asyncio.to_thread(
                self.restore,
                session_id,
            )
            session = self.sessions.get(session_id)
        if session is None:
            raise ValueError(f"session not found: {session_id}")
        async with session.manual_prompt_guard():
            was_running = session.is_query_active
            # 运行中但没有活动查询的循环可能在等人工输入，只注入、不重启；
            # 只有已暂停会话挂着的 task 才是排空超时留下的残留。
            leftover_runtime = session.state.value == "idle" and self.has_runtime(session_id)
            if was_running or leftover_runtime:
                drained = await self.pause(session_id)
                if not drained:
                    raise RuntimeError(
                        f"session {session_id} did not drain; prompt was not delivered"
                    )
            await self.write(session_id, text)
            if was_running or session.state.value == "idle":
                await self.resume(session_id)
                return True
            return False


def bind_session_input(
    orchestrator: Orchestrator,
) -> tuple[DirectWritePolicy, InjectPrompt, SendMessage]:
    """惰性绑定同一个直写守卫与写入原语，保持恢复和取消顺序。"""
    policy = DirectWritePolicy(
        lambda sid: orchestrator.affiliation.resolve(sid),
        lambda rid: orchestrator.run_store.get(rid),
    )

    async def write(sid: str, text: str) -> None:
        """调用时取当前宿主原语。"""
        await orchestrator.inject_prompt(sid, text)

    return (
        policy,
        InjectPrompt(policy, write),
        SendMessage(
            policy,
            SessionLookup.bind(orchestrator),
            lambda sid: orchestrator.restore_session_from_store(sid),
            lambda sid: orchestrator.has_running_runtime(sid),
            lambda sid: orchestrator.pause_session(sid),
            write,
            lambda sid: orchestrator.resume_session(sid),
        ),
    )
