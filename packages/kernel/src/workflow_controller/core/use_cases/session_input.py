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

from dataclasses import dataclass
from typing import TYPE_CHECKING

from workflow_controller.core.runs import RunKind, RunNotFoundError

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable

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
