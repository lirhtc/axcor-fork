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

"""集成协调器：串行集成、按路径构造集成树与两档冲突判定。

本模块是私有仓之外唯一的 git 子进程出口：求限定路径集的变更清单、
三方合并判定与内容生成、把 merge 路径 diff 应用到父树并提交，以及
工作区释放。判定以写者建区时的集成头为公共基准、限定 merge 路径集：
双方变更路径集不相交则按路径构造集成树；相交时按档位处理——可合并
档走三方合并（干净则并入集成树）、严格档直接判冲突。冲突结果携带
冲突路径与双方身份。集成线只前进不回退；已合并回滚的集成线回退与
保留者换序重放也经本模块：回退链先在对象库内构造完成、再一次性
推进根引用与根检出，失败时引用不动。

git 子进程的环境、公共参数与启停取自私有仓模块（``repository.py``）的
公共封装，本模块只把子进程失败转成集成错误。
"""

from __future__ import annotations

__all__ = [
    "MERGE_TREE_MIN_GIT_VERSION",
    "ConflictPolicy",
    "IntegrationConflict",
    "IntegrationCoordinator",
    "IntegrationCoordinatorError",
    "IntegrationSuccess",
    "ReplayStep",
    "WorkspaceTarget",
]

import re
import uuid
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING

from workflow_controller.core.control_leases import guarded_effect
from workflow_controller.core.workspace.oplog import CommitFacts, operation_marker
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    WorkspaceRepositoryError,
    run_git,
    start_git,
)

if TYPE_CHECKING:
    import asyncio
    from collections.abc import Awaitable, Callable, Sequence
    from pathlib import Path

    from workflow_controller.core.control_leases import ControlLeases
    from workflow_controller.core.workspace.repository import WorkspaceRepository

# 新式三方合并写法要求的最低 git 版本
MERGE_TREE_MIN_GIT_VERSION = (2, 38)

# 根检出状态提交的固定排除：用户仓与托管目录（私有仓住在其中，吞入会
# 反噬索引与对象库）
_ROOT_RESERVED_EXCLUDES = (":(exclude).git", ":(exclude).workflow-controller")

_VERSION_PATTERN = re.compile(r"git version (\d+)\.(\d+)")


class IntegrationCoordinatorError(RuntimeError):
    """集成操作失败：一律显式失败，不自动降级。"""


class ConflictPolicy(StrEnum):
    """冲突检测档位：可合并性为准或路径集重叠即违规。"""

    GIT_MERGE = "git_merge"
    STRICT = "strict"


@dataclass(frozen=True)
class WorkspaceTarget:
    """一个可提交的 git 工作区定位：根检出或作用域工作区。"""

    path: Path
    # 根检出无 .git 指针，须经分离环境变量定位私有仓
    separated_env: bool


@dataclass(frozen=True)
class IntegrationConflict:
    """一次集成冲突的完整 payload：路径与双方身份、双侧提交与共同基准。"""

    conflict_paths: tuple[str, ...]
    writer_scope_id: str
    parent_scope_id: str
    base_commit: str
    writer_head: str
    parent_head: str


@dataclass(frozen=True)
class IntegrationSuccess:
    """一次成功集成的结果：父线新头与写者进入父树的路径清单。"""

    new_head: str
    integrated_paths: tuple[str, ...]


@dataclass(frozen=True)
class MergeCandidate:
    """尚未发布的候选，空合入的两个版本相同。"""

    expected_head: str
    candidate_head: str
    integrated_paths: tuple[str, ...]


@dataclass(frozen=True)
class ReplayStep:
    """换序重放的一个保留者：建区基线与其终态提交。"""

    scope_id: str
    base_commit: str
    head_commit: str


class IntegrationCoordinator:
    """一棵作用域树的集成引擎：不持有记录状态，全部参数由调用方显式给出。"""

    def __init__(
        self,
        repository: WorkspaceRepository,
        *,
        conflict_policy: ConflictPolicy = ConflictPolicy.GIT_MERGE,
    ) -> None:
        """绑定私有仓与冲突档位；git 版本核验延后到首次 git 调用前（见 require_git_version）。"""
        self.control: ControlLeases | None = None
        self._repository = repository
        self._conflict_policy = conflict_policy
        self._git_version_verified = False

    @staticmethod
    def _conflict(
        conflict_paths: tuple[str, ...],
        writer_scope_id: str,
        parent_scope_id: str,
        base_commit: str,
        writer_head: str,
        parent_head: str,
    ) -> IntegrationConflict:
        """组装冲突 payload：路径、双方身份、双侧提交与共同基准。"""
        return IntegrationConflict(
            conflict_paths=conflict_paths,
            writer_scope_id=writer_scope_id,
            parent_scope_id=parent_scope_id,
            base_commit=base_commit,
            writer_head=writer_head,
            parent_head=parent_head,
        )

    async def require_git_version(self) -> None:
        """核验 git 版本满足三方合并写法，每个实例只探测一次；不满足即抛错。

        本协调器的 git 入口在每次调用前经过这里；建树入口另在动盘之前显式
        调用，旧 git 不至于先留下半建成的树。
        """
        if self._git_version_verified:
            return
        try:
            out = (await run_git(["--version"])).decode("utf-8", "replace")
        except WorkspaceRepositoryError as exc:
            raise IntegrationCoordinatorError(str(exc)) from exc
        matched = _VERSION_PATTERN.search(out)
        if matched is None:
            raise IntegrationCoordinatorError(f"无法解析 git 版本输出：{out.strip()}")
        version = (int(matched.group(1)), int(matched.group(2)))
        if version < MERGE_TREE_MIN_GIT_VERSION:
            raise IntegrationCoordinatorError(
                f"git 版本过低，无法使用三方合并写法：{version} < {MERGE_TREE_MIN_GIT_VERSION}"
            )
        self._git_version_verified = True

    async def integrate_writer(
        self,
        *,
        writer_scope_id: str,
        parent_scope_id: str,
        base_commit: str,
        writer_head: str,
        parent_head: str,
        parent_target: WorkspaceTarget,
        merge_pathspecs: Sequence[str],
        commit_message: str,
        before_publish: Callable[[], Awaitable[None]] | None = None,
    ) -> IntegrationSuccess | IntegrationConflict:
        """在父闸门内构造候选，再核实发布条件并同步目录。"""
        candidate = await self.prepare_merge(
            writer_scope_id=writer_scope_id,
            parent_scope_id=parent_scope_id,
            base_commit=base_commit,
            writer_head=writer_head,
            parent_head=parent_head,
            merge_pathspecs=merge_pathspecs,
            commit_message=commit_message,
        )
        if isinstance(candidate, IntegrationConflict):
            return candidate
        await self._verify_checkout(parent_target, parent_head, merge_pathspecs)
        if before_publish is not None:
            await before_publish()
        if candidate.candidate_head != candidate.expected_head:
            with guarded_effect(self.control, self._repository.tree_id, "publish"):
                await self._compare_and_swap(parent_target, candidate)
                await self.finish_checkout(
                    parent_target,
                    candidate.expected_head,
                    candidate.candidate_head,
                    merge_pathspecs,
                )
        return IntegrationSuccess(candidate.candidate_head, candidate.integrated_paths)

    async def prepare_merge(
        self,
        *,
        writer_scope_id: str,
        parent_scope_id: str,
        base_commit: str,
        writer_head: str,
        parent_head: str,
        merge_pathspecs: Sequence[str],
        commit_message: str,
    ) -> MergeCandidate | IntegrationConflict:
        """按两档判定把写者的 merge 路径 diff 并入父树。

        公式：以写者建区基线为公共基准求双方限定路径集，不相交则构造
        集成树；相交时严格档判冲突、可合并档走三方合并。写者无 merge
        路径变更时为空集成，父线不动。
        """
        writer_paths = await self.changed_paths(base_commit, writer_head, merge_pathspecs)
        if not writer_paths:
            return MergeCandidate(parent_head, parent_head, ())
        parent_paths = await self.changed_paths(base_commit, parent_head, merge_pathspecs)
        overlap = sorted(set(writer_paths) & set(parent_paths))
        if overlap and self._conflict_policy is ConflictPolicy.STRICT:
            return self._conflict(
                tuple(overlap),
                writer_scope_id,
                parent_scope_id,
                base_commit,
                writer_head,
                parent_head,
            )
        # 构造只含 merge 路径变更的写者侧树，再以公共基准做三方合并：
        # 自建与共享类路径既不在基准也不在父侧，完整合并会把它们带进父树，
        # 先行限定是集成线不被污染的前提
        writer_restricted = await self._build_restricted_commit(
            base_commit=base_commit,
            head=writer_head,
            merge_pathspecs=merge_pathspecs,
            message=f"merge-path delta of {writer_scope_id}",
        )
        merged_tree, conflict_paths = await self._merge_trees(
            base=base_commit, ours=parent_head, theirs=writer_restricted
        )
        if merged_tree is None:
            return self._conflict(
                tuple(conflict_paths),
                writer_scope_id,
                parent_scope_id,
                base_commit,
                writer_head,
                parent_head,
            )
        new_head = (
            await self._run_repo_git(
                ["commit-tree", merged_tree, "-p", parent_head, "-m", commit_message]
            )
        ).strip()
        return MergeCandidate(parent_head, new_head, tuple(writer_paths))

    async def changed_paths(self, base: str, head: str, pathspecs: Sequence[str]) -> list[str]:
        """求 base..head 限定路径集的变更路径（重命名按旧删新增计）。"""
        out = await self._run_repo_git(
            ["diff", "--name-only", "-z", "--no-renames", base, head, "--", *pathspecs]
        )
        return [path for path in out.split("\0") if path]

    async def is_ancestor(self, ancestor: str, descendant: str) -> bool:
        """谱系判定：ancestor 是否为 descendant 的祖先（含相等）。"""
        proc = await self._start_repo_git(["merge-base", "--is-ancestor", ancestor, descendant])
        await proc.communicate()
        if proc.returncode == 0:
            return True
        if proc.returncode == 1:
            return False
        raise IntegrationCoordinatorError(
            f"git merge-base --is-ancestor 失败（rc={proc.returncode}）：{ancestor} → {descendant}"
        )

    async def commit_exists(self, commit: str) -> bool:
        """提交对象是否存在于私有仓。"""
        proc = await self._start_repo_git(
            ["rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}"]
        )
        await proc.communicate()
        return proc.returncode == 0

    async def read_commit_facts(self, commit: str) -> CommitFacts | None:
        """读一条提交的父提交与提交信息（操作日志判据核验的事实源）。"""
        out = await self._run_repo_git(["log", "-1", "--pretty=%P%x00%B", commit])
        parent, _, message = out.partition("\0")
        first_parent = parent.strip().split(" ", 1)[0] if parent.strip() else ""
        return CommitFacts(parent=first_parent, message=message) if first_parent else None

    async def version_history(self, head: str) -> tuple[tuple[str, str | None], ...]:
        """沿首父链读取版本和产生版本的写者，保留没有写者的基线与目录提交。"""
        subjects = await self._first_parent_subjects(head)
        return tuple(
            (
                commit,
                subject.removeprefix("integrate ").strip()
                if subject.startswith("integrate ")
                else None,
            )
            for commit, subject in reversed(subjects)
        )

    async def line_integration_order(self, head: str) -> list[tuple[str, str]]:
        """按发布时间取出实际产生新版本的作用域。"""
        return [(scope, version) for version, scope in await self.version_history(head) if scope]

    async def first_parent_commits(self, head: str) -> set[str]:
        """集成线首父链上的全部提交（含 head 与基线种子）。"""
        return {commit for commit, _subject in await self._first_parent_subjects(head)}

    async def earliest_line_commit(self, head: str, commits: Sequence[str]) -> str | None:
        """求一组提交在集成线首父链上的最早者（离头最远）；缺失任一返回 None。"""
        order = {
            commit: index
            for index, (commit, _subject) in enumerate(await self._first_parent_subjects(head))
        }
        positions = [order.get(commit) for commit in commits]
        if any(position is None for position in positions):
            return None
        return commits[max(range(len(commits)), key=lambda index: positions[index])]

    async def root_status_clean(
        self, root_checkout: Path, exclude_pathspecs: Sequence[str]
    ) -> bool:
        """根检出在集成线路径面上是否存在未提交变化（自建产物不在此面）。

        root_checkout 须取根记录的检出落点：分离环境共用私有仓共享索引，
        落点错位时读出的状态不代表根检出现场。
        """
        target = WorkspaceTarget(path=root_checkout, separated_env=True)
        restriction = [".", *_ROOT_RESERVED_EXCLUDES, *exclude_pathspecs]
        status = await self._run_target_git(target, ["status", "--porcelain", "--", *restriction])
        return not status.strip()

    async def retract_line_to(
        self,
        *,
        target_commit: str,
        replay: Sequence[ReplayStep],
        merge_pathspecs: Sequence[str],
        client_op_id: str,
    ) -> str:
        """在对象库内构造回退后的新线：reset 到目标后按序重放保留者 diff。

        只产生提交对象、不动任何引用——任一重放步冲突即抛错，旧线完好。
        冲突并非构造上不可能：保留者建区基线早于回退点时，其原集成之所
        以干净可能依赖某个现已被失效的写者，去掉它之后碰撞就暴露出来。
        无保留者时新线即目标提交本身。
        """
        new_head = target_commit
        for step in replay:
            restricted = await self._build_restricted_commit(
                base_commit=step.base_commit,
                head=step.head_commit,
                merge_pathspecs=merge_pathspecs,
                message=f"merge-path delta of {step.scope_id}",
            )
            merged_tree, conflict_paths = await self._merge_trees(
                base=step.base_commit, ours=new_head, theirs=restricted
            )
            if merged_tree is None:
                raise IntegrationCoordinatorError(
                    f"保留者重放出现合并冲突：{step.scope_id} 冲突路径 {conflict_paths}"
                    "（保留者建区基线早于回退点时可能发生；"
                    "可将其一并纳入回滚目标，或改为从头运行）"
                )
            message = f"integrate {step.scope_id}\n\n{operation_marker(client_op_id)}"
            new_head = (
                await self._run_repo_git(
                    ["commit-tree", merged_tree, "-p", new_head, "-m", message]
                )
            ).strip()
        return new_head

    async def publish_retraction(
        self,
        root_checkout: Path,
        old: str,
        new: str,
        specs: Sequence[str],
        *,
        recovering: bool = False,
    ) -> None:
        """仅切换预期旧头；若崩溃时已切换，核实索引后只补检出。"""
        target = WorkspaceTarget(path=root_checkout, separated_env=True)
        actual = await self._repository.resolve_ref(ROOT_INTEGRATION_REF)
        if recovering and actual == new:
            await self.finish_checkout(target, old, new, specs)
            return
        if actual != old:
            raise IntegrationCoordinatorError("撤回前公共头已变化")
        await self._verify_checkout(target, old, specs)
        if old == new:
            return
        with guarded_effect(self.control, self._repository.tree_id, "retract"):
            await self._compare_and_swap(target, MergeCandidate(old, new, ()))
            await self.advance_root_checkout(root_checkout, new)
            await self._verify_checkout(target, new, specs)

    async def advance_root_checkout(self, root_checkout: Path, new_head: str) -> None:
        """同步已切换的公共头，双树检出遇到并发文件改动时拒绝覆盖。"""
        target = WorkspaceTarget(path=root_checkout, separated_env=True)
        if self.control is not None and not self.control.admission_open(self._repository.tree_id):
            raise PermissionError("workspace admission unavailable")
        if await self._repository.resolve_ref(ROOT_INTEGRATION_REF) != new_head:
            raise IntegrationCoordinatorError("检出前公共头已变化")
        index = (await self._run_target_git(target, ["write-tree"])).strip()
        if (
            not any(root_checkout.iterdir())
            and index == (await self._run_repo_git(["rev-parse", f"{new_head}^{{tree}}"])).strip()
        ):
            # 单会话内部根目录首次物化，复用的索引已是目标树。
            await self._run_target_git(target, ["checkout-index", "--all"])
        else:
            await self._run_target_git(target, ["read-tree", "-u", "-m", index, new_head])

    async def commit_pending_state(
        self,
        target: WorkspaceTarget,
        *,
        exclude_pathspecs: Sequence[str],
        message: str,
    ) -> str:
        """把目标工作区未提交状态按排除规格落成提交，返回当前头。

        排除规格须为 git 就绪形态（带魔法前缀）；清单外的内容全部视
        为该工作区的真实写入并落账（含被 .gitignore 忽略但按清单应
        保留到检查点的新增文件），暂存后索引无差异时不产生空提交（嵌
        套仓内部的未跟踪文件不会改动外层索引）。根检出另固定排除用户
        仓与托管目录。
        """
        restriction = [".", *exclude_pathspecs]
        if target.separated_env:
            restriction = [".", *_ROOT_RESERVED_EXCLUDES, *exclude_pathspecs]
        with guarded_effect(self.control, self._repository.tree_id, "commit"):
            await self._run_target_git(target, ["add", "-A", "--force", "--", *restriction])
            staged = await self._run_target_git(
                target, ["diff", "--cached", "--name-only", "--ignore-submodules=none", "-z"]
            )
            if staged:
                await self._run_target_git(target, ["commit", "--quiet", "--message", message])
        return (await self._run_target_git(target, ["rev-parse", "HEAD"])).strip()

    async def release_worktree(self, workspace_path: Path) -> None:
        """释放作用域工作区：移除工作树与登记元数据，分支保留。"""
        await self._run_repo_git(["worktree", "remove", "--force", str(workspace_path)])

    async def _first_parent_subjects(self, head: str) -> list[tuple[str, str]]:
        """首父链的 (提交, 主题) 对，按时间倒序（新在前）。"""
        out = await self._run_repo_git(["log", "--first-parent", "--pretty=%H%x00%s", head])
        pairs: list[tuple[str, str]] = []
        for line in out.splitlines():
            commit, _, subject = line.partition("\0")
            if commit:
                pairs.append((commit, subject))
        return pairs

    async def _build_restricted_commit(
        self, *, base_commit: str, head: str, merge_pathspecs: Sequence[str], message: str
    ) -> str:
        """构造只含限定路径变更的提交：基准树应用限定 diff 后落提交对象。"""
        patch = await self._run_repo_git_bytes(
            ["diff", "--binary", base_commit, head, "--", *merge_pathspecs]
        )
        temp_index = self._repository.repo_dir / f"index.restrict-{uuid.uuid4().hex}"
        try:
            await self._run_repo_git(["read-tree", base_commit], index_file=temp_index)
            await self._run_repo_git(
                ["apply", "--cached", "--binary", "-"],
                index_file=temp_index,
                input_bytes=patch,
            )
            tree = (await self._run_repo_git(["write-tree"], index_file=temp_index)).strip()
        finally:
            temp_index.unlink(missing_ok=True)
        return (
            await self._run_repo_git(["commit-tree", tree, "-p", base_commit, "-m", message])
        ).strip()

    async def _merge_trees(
        self, *, base: str, ours: str, theirs: str
    ) -> tuple[str | None, list[str]]:
        """三方合并判定：干净返回 (树, [])，冲突返回 (None, 冲突路径)。"""
        proc = await self._start_repo_git(
            [
                "merge-tree",
                "--write-tree",
                "-z",
                "--name-only",
                f"--merge-base={base}",
                ours,
                theirs,
            ]
        )
        stdout_bytes, _ = await proc.communicate()
        stdout = stdout_bytes.decode("utf-8", "surrogateescape")
        if proc.returncode not in (0, 1):
            raise IntegrationCoordinatorError(
                f"git merge-tree 失败（rc={proc.returncode}）：{stdout[-500:]}"
            )
        tokens = stdout.split("\0")
        if not tokens or not tokens[0]:
            raise IntegrationCoordinatorError(f"merge-tree 输出缺失树标识：{stdout!r}")
        tree = tokens[0]
        conflict_paths: list[str] = []
        for token in tokens[1:]:
            if not token:
                break
            conflict_paths.append(token)
        if proc.returncode == 1:
            return None, conflict_paths
        return tree, []

    async def _compare_and_swap(self, target: WorkspaceTarget, candidate: MergeCandidate) -> None:
        """引用不再是预期值时，Git 拒绝切换。"""
        await self._run_target_git(
            target, ["update-ref", "HEAD", candidate.candidate_head, candidate.expected_head]
        )

    async def _verify_checkout(
        self, target: WorkspaceTarget, expected: str, pathspecs: Sequence[str]
    ) -> None:
        """确认实际引用与受管目录一致，拒绝覆盖外来改动。"""
        specs = [*pathspecs, *(_ROOT_RESERVED_EXCLUDES if target.separated_env else ())]
        status = await self._run_target_git(target, ["status", "--porcelain", "--", *specs])
        head = (await self._run_target_git(target, ["rev-parse", "HEAD"])).strip()
        if head != expected or status.strip():
            raise IntegrationCoordinatorError("父引用或工作区已变化，停止发布并保留现场")

    async def finish_checkout(
        self, target: WorkspaceTarget, old: str, new: str, pathspecs: Sequence[str]
    ) -> None:
        """切换后或重启时同步文件，未知索引或脏文件不能强制重置。"""
        if self.control is not None and not self.control.admission_open(self._repository.tree_id):
            raise PermissionError("workspace admission unavailable")
        head = (await self._run_target_git(target, ["rev-parse", "HEAD"])).strip()
        if head != new:
            raise IntegrationCoordinatorError("父引用已变化，停止检出")
        index = (await self._run_target_git(target, ["write-tree"])).strip()
        new_tree = (await self._run_repo_git(["rev-parse", f"{new}^{{tree}}"])).strip()
        if index != new_tree:
            old_tree = (await self._run_repo_git(["rev-parse", f"{old}^{{tree}}"])).strip()
            if index != old_tree:
                raise IntegrationCoordinatorError("索引既非旧树也非新树，停止检出")
            with guarded_effect(self.control, self._repository.tree_id, "checkout"):
                await self._run_target_git(target, ["read-tree", "-u", "-m", old, new])
        await self._verify_checkout(target, new, pathspecs)

    async def _run_repo_git(
        self,
        args: Sequence[str],
        *,
        index_file: Path | None = None,
        input_bytes: bytes | None = None,
    ) -> str:
        """私有仓级 git 调用，成功返回 stdout 文本。"""
        return (
            await self._run_git(
                args,
                git_dir=self._repository.repo_dir,
                index_file=index_file,
                input_bytes=input_bytes,
            )
        ).decode("utf-8", "surrogateescape")

    async def _run_repo_git_bytes(
        self, args: Sequence[str], *, index_file: Path | None = None
    ) -> bytes:
        """私有仓级 git 调用，成功返回 stdout 原始字节（补丁等二进制）。"""
        return await self._run_git(args, git_dir=self._repository.repo_dir, index_file=index_file)

    async def _run_target_git(self, target: WorkspaceTarget, args: Sequence[str]) -> str:
        """目标工作区级 git 调用：根检出走分离环境，工作区走 .git 指针。"""
        raw = await self._run_git(
            args,
            git_dir=self._repository.repo_dir if target.separated_env else None,
            work_tree=target.path if target.separated_env else None,
            cwd=None if target.separated_env else target.path,
        )
        return raw.decode("utf-8", "surrogateescape")

    async def _start_repo_git(self, args: Sequence[str]) -> asyncio.subprocess.Process:
        """启动私有仓级 git 子进程（冲突判定需读退出码，不走统一封装）。"""
        return await self._start_git(args, git_dir=self._repository.repo_dir)

    async def _start_git(
        self,
        args: Sequence[str],
        *,
        git_dir: Path | None = None,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
    ) -> asyncio.subprocess.Process:
        """按分离环境约定启动 git 子进程；git 缺失转集成错误。"""
        await self.require_git_version()
        try:
            return await start_git(
                args, git_dir=git_dir, work_tree=work_tree, index_file=index_file, cwd=cwd
            )
        except WorkspaceRepositoryError as exc:
            raise IntegrationCoordinatorError(str(exc)) from exc

    async def _run_git(
        self,
        args: Sequence[str],
        *,
        git_dir: Path | None = None,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
        input_bytes: bytes | None = None,
    ) -> bytes:
        """执行 git 子进程：成功返回 stdout 字节，失败转集成错误。"""
        await self.require_git_version()
        try:
            return await run_git(
                args,
                git_dir=git_dir,
                work_tree=work_tree,
                index_file=index_file,
                cwd=cwd,
                input_bytes=input_bytes,
            )
        except WorkspaceRepositoryError as exc:
            raise IntegrationCoordinatorError(str(exc)) from exc
