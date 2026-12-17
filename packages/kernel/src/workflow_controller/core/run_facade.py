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

"""兼容查询沿用业务 ID，资源组可以在重开时更换。"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from workflow_controller.core.runs import RunRecord, RunStore


class RunFacade:
    def __init__(self, store: RunStore) -> None:
        self._store = store

    async def get(self, run_id: str) -> RunRecord:
        return await self._store.get(run_id)

    async def list(self, *, include_implicit: bool, status: str | None) -> list[RunRecord]:
        return await self._store.list_runs(include_implicit=include_implicit, status=status)

    async def reopen(self, run_id: str) -> RunRecord:
        return await self._store.reopen(run_id)

    async def pending_deletions(self) -> list[str]:
        if not await self._store.has_runs_table():
            return []
        return await self._store.pending_deletions()
