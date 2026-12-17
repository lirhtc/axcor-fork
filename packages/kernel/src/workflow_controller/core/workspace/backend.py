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

"""工作区副本的创建、定位和释放。"""

from __future__ import annotations

from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

from workflow_controller.core.workspace.repository import ROOT_INTEGRATION_REF, ROOT_SEED_REF

if TYPE_CHECKING:
    from workflow_controller.core.workspace.integration import IntegrationCoordinator
    from workflow_controller.core.workspace.manifest import WorkspaceManifest
    from workflow_controller.core.workspace.repository import (
        RootRefs,
        ScopeWorkspace,
        WorkspaceRepository,
    )


class WorkspaceBackend(Protocol):
    """管理副本，位置引用必须可在另一个进程重开。"""

    @property
    def root_dir(self) -> Path: ...
    async def initialize(self) -> RootRefs: ...
    async def current_head(self) -> str | None: ...
    async def source_head(self, ref: str) -> str | None: ...
    def copy_key(self, key: str) -> str: ...
    async def materialize(
        self, key: str, *, base: str, from_root: bool, directory: Path | None
    ) -> ScopeWorkspace: ...
    def reference(self, workspace: ScopeWorkspace) -> str: ...
    def locate(self, ref: str) -> tuple[Path, str]: ...
    async def release(self, ref: str) -> None: ...


class GitWorkspaceBackend:
    """将持久化的副本引用映射到私有仓的 worktree 和分支。"""

    def __init__(
        self,
        repository: WorkspaceRepository,
        coordinator: IntegrationCoordinator,
        manifest: WorkspaceManifest,
    ) -> None:
        """共享当前树的私有仓、工作树管理与文件策略。"""
        self._repository = repository
        self._coordinator = coordinator
        self._manifest = manifest

    @property
    def root_dir(self) -> Path:
        """返回默认根检出目录。"""
        return self._repository.root_dir

    async def initialize(self) -> RootRefs:
        """导入种子，公共版本排除写者本地文件。"""
        return await self._repository.import_baseline(
            writer_local_pathspecs=self._manifest.git_writer_local_specs()
        )

    async def current_head(self) -> str | None:
        """读取公共版本，引用缺失时返回 None。"""
        return await self._repository.resolve_ref(ROOT_INTEGRATION_REF)

    async def source_head(self, ref: str) -> str | None:
        """副本释放后仍从保留的分支读取版本。"""
        _, branch = self.locate(ref)
        return await self._repository.resolve_ref(f"refs/heads/{branch}") if branch else None

    def copy_key(self, key: str) -> str:
        """操作日志保留旧版分支字段。"""
        return self._repository.scope_branch_for(key)

    async def materialize(
        self, key: str, *, base: str, from_root: bool, directory: Path | None
    ) -> ScopeWorkspace:
        """仅第一层从种子补文件，失败时清理本次创建的副本。"""
        seed = await self._repository.resolve_ref(ROOT_SEED_REF) if from_root else None
        specs = self._manifest.git_materialize_specs() if from_root else ()
        candidate = directory if directory is not None else self._repository.workspace_dir_for(key)
        existed = candidate.exists()
        previous = await self._repository.resolve_ref(f"refs/heads/{self.copy_key(key)}")
        try:
            return await self._repository.create_scope_workspace(
                key,
                base_commit=base,
                materialize_from=seed,
                materialize_pathspecs=specs,
                workspace_dir=directory,
            )
        except Exception:
            if previous is None:
                if not existed and candidate.exists():
                    with suppress(Exception):
                        await self._coordinator.release_worktree(candidate)
                with suppress(Exception):
                    await self._repository.delete_scope_branch(key)
            raise

    @staticmethod
    def reference(workspace: ScopeWorkspace) -> str:
        """旧记录用最后一个竖线分隔目录和分支。"""
        return f"{workspace.path.as_posix()}|{workspace.branch}"

    @staticmethod
    def locate(ref: str) -> tuple[Path, str]:
        """允许目录中出现竖线。"""
        path, _, branch = ref.rpartition("|")
        return Path(path), branch

    async def release(self, ref: str) -> None:
        """保留分支，已移除的副本不重复删除。"""
        path, _ = self.locate(ref)
        if path.exists():
            await self._coordinator.release_worktree(path)
