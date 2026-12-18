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

"""私有仓：作用域树的 git 文件态基座。

私有仓住 ``<root>/.workflow-controller/scopes/<tree_id>/repo.git``，对象库与
refs 完全独立于用户仓；根检出以 ``GIT_DIR``/``GIT_WORK_TREE`` 分离操作，根目录
不出现任何内核 git 元数据，用户仓自身零改动。基线导入捕获工作树实际状态
（脏文件、未跟踪文件、用户 ``.git`` 的保留路径镜像），产出根双引用：seed 为
全量不可变基线，集成线头只含 merge 路径状态。首层作用域自集成头检出、从
seed 物化 writer_local 路径后提交建区基线。

Git 细节和集成协调器共用的命令执行见 git_adapter。
"""

from __future__ import annotations

__all__ = [
    "INNER_GIT_RESERVED_PATH",
    "ROOT_INTEGRATION_REF",
    "ROOT_SEED_REF",
    "RootRefs",
    "ScopeWorkspace",
    "WorkspaceRepository",
    "WorkspaceRepositoryError",
    "run_git",
    "start_git",
]

import string
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.core.workspace.git_adapter import (
    INNER_GIT_RESERVED_PATH,
    ROOT_INTEGRATION_REF,
    ROOT_SEED_REF,
    GitWorkspace,
    WorkspaceRepositoryError,
    run_git,
    start_git,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

# 作用域分支前缀，作用域工作区与检查点提交一律落该命名空间
_SCOPE_BRANCH_PREFIX = "scope/"

# 作用域键进入分支名/目录名时原样保留的字符；其余字符（含 % 自身）按 UTF-8 逐字节 %XX 编码
_SCOPE_KEY_SAFE_CHARS = frozenset(string.ascii_letters + string.digits + "_-")


def _escape_scope_key(scope_key: str) -> str:
    """作用域键转义为合法且互不冲突的分支名/目录名组件。"""
    escaped: list[str] = []
    for char in scope_key:
        if char in _SCOPE_KEY_SAFE_CHARS:
            escaped.append(char)
        else:
            escaped.append(
                "".join(f"%{byte:02X}" for byte in char.encode("utf-8", "surrogatepass"))
            )
    return "".join(escaped)


@dataclass(frozen=True)
class RootRefs:
    """根双引用：seed 检查点与集成线头。"""

    seed_checkpoint: str
    integration_head: str


@dataclass(frozen=True)
class ScopeWorkspace:
    """作用域工作区建区结果。"""

    scope_key: str
    path: Path
    branch: str
    base_commit: str


class WorkspaceRepository:
    """一棵作用域树的私有仓。"""

    def __init__(self, root_dir: Path, tree_id: str) -> None:
        """绑定根目录与树标识（run_id 或 session_id），派生私有仓布局。"""
        if not tree_id:
            raise WorkspaceRepositoryError("tree_id 不能为空")
        self.root_dir = Path(root_dir).expanduser().resolve()
        self.tree_id = tree_id
        self.tree_dir = self.root_dir / ".workflow-controller" / "scopes" / tree_id
        self.repo_dir = self.tree_dir / "repo.git"
        self._git = GitWorkspace(self.root_dir, self.tree_dir, self.repo_dir)
        self.workspaces_dir = self.tree_dir / "workspaces"

    @staticmethod
    def scope_branch_for(scope_key: str) -> str:
        """作用域键对应的作用域分支名（建区与建区意图落账共用同一映射）。"""
        return f"{_SCOPE_BRANCH_PREFIX}{_escape_scope_key(scope_key)}"

    def workspace_dir_for(self, scope_key: str) -> Path:
        """作用域键的默认工作区目录：新名把转义字节写作 ~XX（免被 CLI 按 URL 解码）。

        结果依赖文件系统当前状态（升级前的 %XX 旧目录存在且新目录未建时沿用旧名），
        同一键可随目录出现/消失解析出不同路径：调用方须每次重新求值，不得跨
        创建/释放周期缓存；Git 分支名仍用 %XX 转义。
        """
        escaped = _escape_scope_key(scope_key)
        legacy = self.workspaces_dir / escaped
        if "%" not in escaped:
            return legacy
        safe = self.workspaces_dir / escaped.replace("%", "~")
        # 既有工作区与中断建区的残留保持原落点
        return legacy if legacy.exists() and not safe.exists() else safe

    async def import_baseline(self, *, writer_local_pathspecs: Sequence[str]) -> RootRefs:
        """导入基线并建立根双引用；私有仓已存在、git 缺失或基线含 gitlink 时拒绝。"""
        seed, head = await self._git.import_baseline(writer_local_pathspecs=writer_local_pathspecs)
        return RootRefs(seed_checkpoint=seed, integration_head=head)

    async def create_scope_workspace(
        self,
        scope_key: str,
        *,
        base_commit: str,
        materialize_from: str | None = None,
        materialize_pathspecs: Sequence[str] = (),
        workspace_dir: Path | None = None,
    ) -> ScopeWorkspace:
        """建作用域工作区：自 base_commit 检出、按需物化路径后提交建区基线。

        workspace_dir 显式指定落点（默认 ``workspaces/<转义作用域键>``）；
        分支名与默认目录名均取转义作用域键——单会话主写者的固定
        ``root/`` 落点用它保住建区代次命名的分支空间。
        """
        return await self.checkout_scope(
            scope_key,
            base_commit=base_commit,
            materialize_from=materialize_from,
            materialize_pathspecs=materialize_pathspecs,
            workspace_dir=workspace_dir,
            claim=None,
        )

    async def checkout_scope(
        self,
        scope_key: str,
        *,
        base_commit: str,
        materialize_from: str | None,
        materialize_pathspecs: Sequence[str],
        workspace_dir: Path | None,
        claim: str | None,
    ) -> ScopeWorkspace:
        """按意图检出并提交，托管工作树的临时锁由记账方解除。"""
        if not scope_key or "/" in scope_key:
            raise WorkspaceRepositoryError(f"非法 scope_key：{scope_key!r}")
        branch = self.scope_branch_for(scope_key)
        workspace_path = (
            workspace_dir if workspace_dir is not None else self.workspace_dir_for(scope_key)
        )
        if workspace_path.exists() or workspace_path.is_symlink():
            raise WorkspaceRepositoryError(f"作用域工作区已存在：{workspace_path}")
        await self._git.add_worktree(
            workspace_path, branch, base_commit, materialize_from, materialize_pathspecs, claim
        )
        message = f"scope {scope_key} base"
        if claim:
            message += f"\n\n{claim}"
        base_commit_after_materialize = await self.commit_workspace_state(workspace_path, message)
        return ScopeWorkspace(
            scope_key=scope_key,
            path=workspace_path,
            branch=branch,
            base_commit=base_commit_after_materialize,
        )

    async def unlock_preparation(self, scope_key: str, claim: str) -> None:
        """已记新头后才允许解除托管工作树的建区锁。"""
        await self._git.unlock_preparation(self.workspace_dir_for(scope_key), claim)

    async def scope_resources_present(self, path: Path, branch: str) -> bool:
        """任一路径、引用或工作树登记仍在就不能当作空闲。"""
        return (
            path.exists()
            or path.is_symlink()
            or await self.resolve_ref(f"refs/heads/{branch}") is not None
            or await self._git.has_registration(path)
        )

    async def matches_checkout(self, path: Path, branch: str) -> bool:
        """核实该目录当前仍是指定分支的工作区。"""
        return await self._git.matches_checkout(path, branch)

    async def discard_preparation(
        self, scope_key: str, path: Path, parent_ref: str, base: str, claim: str | None
    ) -> None:
        """仅授权私有仓内的默认托管目录，禁止追随被替换的路径。"""
        branch = self.scope_branch_for(scope_key)
        if not await self.scope_resources_present(path, branch):
            return
        if (
            not claim
            or path != self.workspace_dir_for(scope_key)
            or path.resolve() != path
            or self.repo_dir.resolve() != self.repo_dir
        ):
            raise WorkspaceRepositoryError(f"无法确认托管建区归属，保留现场：{path}")
        await self._git.discard_preparation(path, branch, parent_ref, base, claim)

    async def commit_workspace_state(self, workspace_path: Path, message: str) -> str:
        """全量暂存并提交工作区当前状态，返回提交号。"""
        return await self._git.commit_workspace_state(workspace_path, message)

    async def resolve_ref(self, ref: str) -> str | None:
        """解析完整引用名到提交号；引用不存在返回 None。"""
        return await self._git.resolve_ref(ref)

    async def delete_scope_branch(self, scope_key: str) -> None:
        """删除作用域键对应的那一条分支；旧代次分支是回退重放的事实源，不在删除面。"""
        await self._git.delete_branch(self.scope_branch_for(scope_key))
