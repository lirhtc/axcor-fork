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

"""异步读取公共版本、发布次序和副本基线。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState
from workflow_controller.plugin._workspace_versions import (
    Publication,
    WorkspaceVersions,
    WriterVersion,
)

if TYPE_CHECKING:
    from workflow_controller.core.workspace.backend import WorkspaceBackend
    from workflow_controller.core.workspace.integration import IntegrationCoordinator
    from workflow_controller.core.workspace.manifest import WorkspaceManifest
    from workflow_controller.core.workspace.scope_tree import ScopeRecord, ScopeTree


class StaleWorkspaceVersionsError(RuntimeError):
    """查询途中公共版本或作用域记录有变化。"""


class WorkspaceVersionReader:
    """只读查询，允许先前重放保留的副本基线位于旧线上。"""

    def __init__(
        self,
        tree: ScopeTree,
        backend: WorkspaceBackend,
        coordinator: IntegrationCoordinator,
        manifest: WorkspaceManifest,
    ) -> None:
        """共享当前运行树。"""
        self._tree = tree
        self._backend = backend
        self._coordinator = coordinator
        self._manifest = manifest

    async def read(self, request_id: str) -> WorkspaceVersions:
        """一次读取前后核实根代次、引用及副本记录。"""
        epoch = self._tree.current_root_epoch
        head = await self._backend.current_head()
        records = await self._tree.list_all_scopes()
        entries = await self._coordinator.version_history(head) if head else ()
        history = tuple(version for version, _ in entries)
        publications = tuple(
            Publication(scope_id, history[index - 1], version)
            for index, (version, scope_id) in enumerate(entries)
            if index and scope_id
        )
        writers = []
        for record in records:
            if (
                record.parent_scope_id == self._tree.root_scope_id
                and record.scope_kind is ScopeKind.MAIN_WRITER
                and record.state
                in (
                    ScopeState.ACTIVE,
                    ScopeState.AWAITING_INTEGRATION,
                    ScopeState.INTEGRATED,
                    ScopeState.RELEASED,
                )
            ):
                writers.append(await self._writer(record, history, publications))
        facts = WorkspaceVersions(request_id, epoch, head, history, publications, tuple(writers))
        if (
            not facts.matches(
                request_id, self._tree.current_root_epoch, await self._backend.current_head()
            )
            or records != await self._tree.list_all_scopes()
        ):
            raise StaleWorkspaceVersionsError(f"读取期间工作区版本已变化：{request_id}")
        return facts

    async def _writer(
        self, record: ScopeRecord, history: tuple[str, ...], publications: tuple[Publication, ...]
    ) -> WriterVersion:
        """空合入需从原始基线和保留分支核实；找不到时显式保留未知。"""
        base = record.integration_base_commit
        visible = await self._visible(base, history, publications)
        settled = record.state in (ScopeState.INTEGRATED, ScopeState.RELEASED)
        source = (
            await self._backend.source_head(record.workspace_ref)
            if settled and record.workspace_ref
            else None
        )
        empty = None
        if settled and source and base and visible is not None:
            if any(item.scope_id == record.scope_id for item in publications):
                empty = False
            else:
                empty = not await self._coordinator.changed_paths(
                    base, source, self._manifest.git_diff_restriction_specs()
                )
        return WriterVersion(
            record.scope_id, record.scope_epoch, base, source, settled, visible, empty
        )

    async def _visible(
        self, base: str | None, history: tuple[str, ...], publications: tuple[Publication, ...]
    ) -> frozenset[str] | None:
        """同线查位置，旧线查祖先关系，缺失基线或公共历史时返回未知。"""
        if not history or not base:
            return None
        if base in history:
            ancestors = set(history[: history.index(base) + 1])
            return frozenset(item.version for item in publications if item.version in ancestors)
        if not await self._coordinator.commit_exists(base):
            return None
        included = []
        for item in publications:
            if await self._coordinator.is_ancestor(item.version, base):
                included.append(item.version)
        return frozenset(included)
