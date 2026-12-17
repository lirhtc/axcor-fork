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

"""工作流应用为 v1 入口编排控制步骤。"""

from __future__ import annotations

import contextlib
from typing import TYPE_CHECKING, Any, Protocol

from workflow_controller.core.runs import RunKind, RunStatus
from workflow_controller.core.status_maps import TERMINAL_STATUSES, next_pause_gear
from workflow_controller.plugin.run_driver import ControlKind, ControlNotification

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Callable, Mapping

    from workflow_controller.core.run_coordinator import RunCoordinator, RunRuntime
    from workflow_controller.core.runs import RunRecord


class GroupOperations(Protocol):
    async def drain_run_task(self, task: asyncio.Task[None]) -> None: ...
    async def gated_run(self, run_id: str) -> RunRecord: ...
    async def begin_pause(
        self, run_id: str, writer: str
    ) -> tuple[RunRecord | None, RunRuntime | None, str | None]: ...
    async def suspend_sessions(self, run_id: str) -> None: ...
    def emit_paused(
        self, run_id: str, rt: RunRuntime | None, payload: dict[str, str] | None
    ) -> None: ...


class WorkflowControls:
    def __init__(
        self, coordinator: RunCoordinator, controls: GroupOperations, timeout: Callable[[], float]
    ) -> None:
        self._coord = coordinator
        self._controls = controls
        self._timeout = timeout

    async def pause(self, run_id: str) -> RunRecord:
        done, rt, _ = await self._controls.begin_pause(run_id, "pause_run")
        if done is not None:
            return done
        await self._controls.suspend_sessions(run_id)
        # 会话已挂起。先投递控制通知，脚本退出才会被识别为暂停结果。
        self._controls.emit_paused(run_id, rt, {"reason": "manual"})
        await self._coord.drain_run_process_spawns(run_id, self._timeout())
        await self._coord.kill_run_processes(run_id)
        return await self._controls.gated_run(run_id)

    async def resume(self, run_id: str, payload: Mapping[str, Any] | None = None) -> RunRecord:
        """先查暂停原因和成员资格，再开准入，最后投递原恢复内容。"""
        coord = self._coord
        run = await self._controls.gated_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run
        status, reason = next_pause_gear("resume_run", run.status, run.pause_reason)
        rt = coord.get_runtime(run_id)
        plan = []
        for row in await coord.list_run_session_rows(run_id):
            if row.paused_by == "run":
                retired = await coord.copy_retired(run_id, row.session_id)
                plan.append((row.session_id, retired))
        await coord.apply_pause_state(run_id, rt, status, reason)
        for sid, retired in plan:
            if not retired and coord.session_is_resumable(sid):
                try:
                    await coord.resume_session(sid)
                except Exception:
                    continue  # 失败保留原暂停记录，允许再次请求
            with contextlib.suppress(Exception):
                await coord.set_session_paused_by(run_id, sid, None)
        if rt is not None:
            coord.notify_run(run_id, ControlNotification(kind=ControlKind.RESUMED, payload=payload))
        return await coord.get_run(run_id)

    async def stop(self, run_id: str) -> RunRecord:
        """受理后禁止新会话，允许旧驱动派发收尾脚本并等待进程退出。"""
        coord = self._coord
        run = await self._controls.gated_run(run_id)
        if run.status in TERMINAL_STATUSES:
            return run  # 已结束的运行保持原结果
        # 受理标记先置位（本段无 await）：mint→spawn 窗口内受理的 stop 不再拉起。
        # container 无 spawn，置位即永久残留（无 run 任务退出可清），不设。
        if run.kind == RunKind.WORKFLOW:
            coord.mark_stop_accepted(run_id)
        await coord.groups.request_stop(run_id)
        await coord.kill_run_processes(run_id)  # 进程组先于 session 停止
        rt = coord.get_runtime(run_id)
        if rt is not None:
            coord.notify_run(run_id, ControlNotification(kind=ControlKind.STOPPED))
            task = coord.get_run_task(run_id)
            if task is not None:
                await self._controls.drain_run_task(task)
        record = await coord.sequence_run_terminal(
            run_id, finish_status=RunStatus.STOPPED, drain_timeout=self._timeout()
        )
        if record is None:
            raise RuntimeError("finish_status 给定时必须返回记录行")
        return record
