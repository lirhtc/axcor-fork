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

"""工作流应用的进度存储和 v1 展示来源选择。"""

from __future__ import annotations

import asyncio
import contextlib
from typing import TYPE_CHECKING, Any, Protocol

from workflow_controller.core.workflow_adoption import adopt_workflow

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

    from workflow_controller.core.control_leases import ControlLeases, Lease
    from workflow_controller.core.runs import RunStore
    from workflow_controller.core.workflow_adoption import Adoption


class WorkflowStore(Protocol):
    async def adopt(self, service: ControlLeases, lease: Lease) -> Adoption: ...
    async def save(self, run_id: str, blob: Mapping[str, Any], *, history: bool) -> int | None: ...
    async def load(self, run_id: str) -> dict[str, Any] | None: ...
    async def projection(self, run_id: str) -> dict[str, Any] | None: ...
    async def save_projection(self, run_id: str, projection: dict[str, Any]) -> None: ...
    async def checkpoint(self, run_id: str, blob: Mapping[str, Any]) -> str: ...


class SQLiteWorkflowStore:
    """复用原表及其提交边界，无需另一条写连接。"""

    def __init__(self, store: RunStore) -> None:
        self._store = store

    async def adopt(self, service: ControlLeases, lease: Lease) -> Adoption:
        """Bind this application store to an authorized successor."""
        if self._store.db_path.resolve() != service.db_path.resolve():
            raise ValueError("wrong workflow database")
        return await asyncio.to_thread(adopt_workflow, service, lease)

    async def save(self, run_id: str, blob: Mapping[str, Any], *, history: bool) -> int | None:
        await self._store.save_driver_state(run_id, dict(blob))
        if history:
            return await self._store.append_driver_snapshot(run_id, dict(blob))
        return None

    async def load(self, run_id: str) -> dict[str, Any] | None:
        return await self._store.load_driver_state(run_id)

    async def projection(self, run_id: str) -> dict[str, Any] | None:
        return await self._store.load_driver_projection(run_id)

    async def save_projection(self, run_id: str, projection: dict[str, Any]) -> None:
        await self._store.save_driver_projection(run_id, projection)

    async def checkpoint(self, run_id: str, blob: Mapping[str, Any]) -> str:
        seq = await self.save(run_id, blob, history=True)
        if seq is None:
            seq = await self._store.latest_driver_snapshot_id(run_id)
        if seq is None:
            raise RuntimeError("编排状态快照版本缺失：检查点前置持久化失败")
        return f"driver-snapshot:{seq}"


async def read_workflow_view(
    store: WorkflowStore,
    run_id: str,
    active: Callable[[], Awaitable[dict[str, Any]]] | None,
) -> dict[str, Any] | None:
    """只在没有结果或读取失败时继续，空字典也是有效结果。"""
    if active is not None:
        with contextlib.suppress(Exception):
            result = await active()
            if result is not None:
                return result
    for read in (store.projection, store.load):
        with contextlib.suppress(Exception):
            result = await read(run_id)
            if result is not None:
                return result
    return None
