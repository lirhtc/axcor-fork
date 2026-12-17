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

"""同一建区请求可交给 Git 或仅拷贝文件的后端。"""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from workflow_controller.core.workspace.backend import GitWorkspaceBackend, WorkspaceBackend
from workflow_controller.core.workspace.integration import IntegrationCoordinator
from workflow_controller.core.workspace.manager import WorkspaceManager
from workflow_controller.core.workspace.manifest import WorkspaceManifest
from workflow_controller.core.workspace.oplog import SagaOplog
from workflow_controller.core.workspace.repository import (
    RootRefs,
    ScopeWorkspace,
    WorkspaceRepository,
)
from workflow_controller.core.workspace.scope_tree import ScopeTree

from ._support import FakeOrchestrator, make_user_root, run_git


class _Files:
    """只有一个版本的副本后端，用目录名重开副本。"""

    def __init__(self, root: Path) -> None:
        """指定只读源。"""
        self.root_dir = root

    async def initialize(self) -> RootRefs:
        """用固定版本。"""
        return RootRefs("v1", "v1")

    async def current_head(self) -> str:
        """返回唯一根版本。"""
        return "v1"

    async def source_head(self, ref: str) -> str:
        """返回唯一源版本。"""
        return "v1"

    def copy_key(self, key: str) -> str:
        """目录名作标识。"""
        return key

    async def materialize(
        self, key: str, *, base: str, from_root: bool, directory: Path | None
    ) -> ScopeWorkspace:
        """复制只读源。"""
        path = directory or self.root_dir.parent / key
        shutil.copytree(self.root_dir, path)
        return ScopeWorkspace(key, path, key, base)

    def reference(self, workspace: ScopeWorkspace) -> str:
        """记录目录。"""
        return workspace.path.as_posix()

    def locate(self, ref: str) -> tuple[Path, str]:
        """取目录与标识。"""
        return Path(ref), Path(ref).name

    async def release(self, ref: str) -> None:
        """清理副本。"""
        if Path(ref).exists():
            shutil.rmtree(ref)


@pytest.mark.parametrize("use_git", [True, False], ids=["git", "files"])
async def test_siblings_and_reopened_reference(tmp_path: Path, *, use_git: bool) -> None:
    """同一基线，各自写入，重开后可重试释放 A 且保留 B。"""
    root = tmp_path / "source"
    make_user_root(root)
    repo = WorkspaceRepository(root, "tree")
    coordinator = IntegrationCoordinator(repo)
    manifest = WorkspaceManifest()

    def open_backend() -> WorkspaceBackend:
        """从原目录重开。"""
        return GitWorkspaceBackend(repo, coordinator, manifest) if use_git else _Files(root)

    if use_git:
        run_git(["init"], root)
    tree = ScopeTree()
    manager = WorkspaceManager(
        repository=repo,
        scope_tree=tree,
        oplog=SagaOplog(tmp_path),
        manifest=manifest,
        integration_coordinator=coordinator,
        backend=open_backend(),
    )
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    a, b = await runner.prepare("a"), await runner.prepare("b")
    assert a.integration_base_commit == b.integration_base_commit
    path_a, path_b = Path(a.workspace_path), Path(b.workspace_path)
    (path_a / "private").write_text("a", encoding="utf-8")
    assert not (path_b / "private").exists()
    record = await manager.get_scope("a")
    assert record is not None and record.workspace_ref
    assert open_backend().locate(record.workspace_ref)[0] == path_a
    await runner.abandon("a", a.scope_epoch)
    await runner.release("a")
    assert not path_a.exists()
    assert (path_b / "design/base.md").is_file()
    if use_git:
        assert not run_git(["rev-list", "--all"], root)
