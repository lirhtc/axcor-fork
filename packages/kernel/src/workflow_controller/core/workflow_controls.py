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

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable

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
