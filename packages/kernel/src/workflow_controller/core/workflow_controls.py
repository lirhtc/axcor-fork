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

from workflow_controller.core.status_maps import TERMINAL_STATUSES, next_pause_gear
from workflow_controller.plugin.run_driver import ControlKind, ControlNotification

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from workflow_controller.core.run_coordinator import RunCoordinator, RunRuntime
    from workflow_controller.core.runs import RunRecord


class GroupOperations(Protocol):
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
