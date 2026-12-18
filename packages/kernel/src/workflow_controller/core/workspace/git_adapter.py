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

"""作用域私有仓的 Git 适配器，与集成协调器共享命令执行与错误语义。"""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence
    from pathlib import Path

# 用户 .git 在基线树中的保留路径：避开 git 保留名，恢复端可按需还原
INNER_GIT_RESERVED_PATH = ".workflow-controller-inner-git"

# 根双引用：seed = 原目录完整初始状态（不可变）；integration = merge 路径集成线
ROOT_SEED_REF = "refs/checkpoints/root-seed"
ROOT_INTEGRATION_REF = "refs/heads/integration/line"

# 基线主趟的固定排除：用户仓（另走保留路径镜像）与私有仓所在目录（防递归）
_BASELINE_EXCLUDE_PATHSPECS = (
    ":(exclude).git",
    ":(exclude).workflow-controller",
)

# 每次 checkout 传入的路径数上限，避免超长命令行
_CHECKOUT_PATH_CHUNK = 200

# 基线含 gitlink 时错误里最多点名的路径数
_GITLINK_REPORT_LIMIT = 10

# 私有仓统一提交身份（经环境变量注入，不落任何全局配置）
_GIT_IDENTITY_ENV = {
    "GIT_AUTHOR_NAME": "workflow-controller-workspace",
    "GIT_AUTHOR_EMAIL": "workflow-controller-workspace@local",
    "GIT_COMMITTER_NAME": "workflow-controller-workspace",
    "GIT_COMMITTER_EMAIL": "workflow-controller-workspace@local",
}

# 全部 git 调用共带的开关：禁自动整理（压实耗时高、不宜异步路径内触发）与签名
_GIT_COMMON_ARGS = (
    "-c",
    "gc.auto=0",
    "-c",
    "maintenance.auto=false",
    "-c",
    "commit.gpgsign=false",
)

# 需要显式管控的分离环境变量（先剥掉环境残留再按需注入）
_SEPARATED_GIT_VARS = ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")


def _git_env(
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
) -> dict[str, str]:
    """git 子进程环境：剥掉分离变量残留后按需注入，并带统一提交身份。"""
    env = dict(os.environ)
    for var in _SEPARATED_GIT_VARS:
        env.pop(var, None)
    if git_dir is not None:
        env["GIT_DIR"] = str(git_dir)
    if work_tree is not None:
        env["GIT_WORK_TREE"] = str(work_tree)
    if index_file is not None:
        env["GIT_INDEX_FILE"] = str(index_file)
    env.update(_GIT_IDENTITY_ENV)
    return env


class WorkspaceRepositoryError(RuntimeError):
    """私有仓操作失败：一律显式失败，不自动降级；git 子进程失败时 returncode 为其退出码。"""

    def __init__(self, message: str, *, returncode: int | None = None) -> None:
        super().__init__(message)
        self.returncode = returncode


def _gitlink_rejection(gitlinks: Sequence[str]) -> str:
    """基线含 gitlink 时的拒绝理由：点名路径，并说明可行的处置。"""
    listed = ", ".join(gitlinks[:_GITLINK_REPORT_LIMIT])
    if len(gitlinks) > _GITLINK_REPORT_LIMIT:
        listed += f" …（共 {len(gitlinks)} 处）"
    return (
        "基线含嵌套 git 仓或子模块（gitlink），其内容在作用域工作区里只是空目录，"
        f"拒绝建树：{listed}。请移除嵌套仓的 .git、将其移出根目录，或不开启工作区隔离"
    )


async def start_git(
    args: Sequence[str],
    *,
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
    cwd: Path | None = None,
) -> asyncio.subprocess.Process:
    """按分离环境约定启动 git 子进程（带公共开关，三条标准流接管道）；git 缺失显式抛错。"""
    # git 取调用时的绝对路径（G.EDV.05）：PATH 可能在导入后变化，不在导入时缓存
    git_bin = shutil.which("git")
    if git_bin is None:
        raise WorkspaceRepositoryError("git 不可用")
    try:
        return await asyncio.create_subprocess_exec(
            git_bin,
            *_GIT_COMMON_ARGS,
            *args,
            cwd=str(cwd) if cwd is not None else None,
            env=_git_env(git_dir, work_tree, index_file),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise WorkspaceRepositoryError("git 不可用") from exc


async def communicate_git(
    proc: asyncio.subprocess.Process, input_bytes: bytes | None = None
) -> tuple[bytes, bytes]:
    """取消时回收子进程和管道，避免退出闸门后仍有写入。"""
    communication = asyncio.create_task(proc.communicate(input_bytes))
    try:
        return await asyncio.shield(communication)
    except asyncio.CancelledError:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                proc.kill()
        while not communication.done():
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.shield(communication)
        if not communication.cancelled():
            communication.exception()
        raise


async def run_git(
    args: Sequence[str],
    *,
    git_dir: Path | None = None,
    work_tree: Path | None = None,
    index_file: Path | None = None,
    cwd: Path | None = None,
    input_bytes: bytes | None = None,
) -> bytes:
    """启动 git 子进程并等待结束：成功返回 stdout 原始字节，非零退出显式抛错（带退出码与 stderr 尾部）。"""
    proc = await start_git(
        args, git_dir=git_dir, work_tree=work_tree, index_file=index_file, cwd=cwd
    )
    stdout_bytes, stderr_bytes = await communicate_git(proc, input_bytes)
    if proc.returncode != 0:
        # stderr 仅供诊断，替换非法字节即可
        stderr = stderr_bytes.decode("utf-8", "replace")
        raise WorkspaceRepositoryError(
            f"git {' '.join(args)} 失败（rc={proc.returncode}）：{stderr.strip()[-500:]}",
            returncode=proc.returncode,
        )
    return stdout_bytes


def _chunked(items: Sequence[str], size: int) -> Iterator[Sequence[str]]:
    """按块切分序列，避免超长命令行。"""
    for start in range(0, len(items), size):
        end = start + size
        yield items[start:end]


@dataclass(frozen=True)
class GitWorkspace:
    """执行一棵树的基线、工作区和引用操作。"""

    root_dir: Path
    tree_dir: Path
    repo_dir: Path

    @staticmethod
    async def _run_git(
        args: Sequence[str],
        *,
        git_dir: Path | None = None,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
        stdin_text: str | None = None,
    ) -> str:
        """执行 git 子进程并返回 stdout 文本。"""
        stdin_bytes = (
            stdin_text.encode("utf-8", "surrogateescape") if stdin_text is not None else None
        )
        stdout_bytes = await run_git(
            args,
            git_dir=git_dir,
            work_tree=work_tree,
            index_file=index_file,
            cwd=cwd,
            input_bytes=stdin_bytes,
        )
        # stdout 可能再经 stdin 交给 git（ls-files 输出进 update-index/checkout）：
        # surrogateescape 保证非 UTF-8 路径字节可往返
        return stdout_bytes.decode("utf-8", "surrogateescape")

    async def import_baseline(self, *, writer_local_pathspecs: Sequence[str]) -> tuple[str, str]:
        """导入基线并建立根双引用；私有仓已存在、git 缺失或基线含 gitlink 时拒绝。"""
        if shutil.which("git") is None:
            raise WorkspaceRepositoryError("git 不可用")
        if self.repo_dir.exists():
            raise WorkspaceRepositoryError(f"私有仓已存在：{self.repo_dir}")
        if not self.root_dir.is_dir():
            raise WorkspaceRepositoryError(f"根目录不存在：{self.root_dir}")
        self.repo_dir.mkdir(parents=True)
        await self._init_bare_repo()
        await self._add_root_worktree_state()
        gitlinks = await self._list_gitlinks()
        if gitlinks:
            # 校验失败不留半成品私有仓：同 run 的重试须再次走到本检查，而不是落到恢复路径
            await asyncio.to_thread(shutil.rmtree, self.repo_dir, ignore_errors=True)
            raise WorkspaceRepositoryError(_gitlink_rejection(gitlinks))
        staging_dir = await asyncio.to_thread(self._stage_inner_git_mirror)
        try:
            if staging_dir is not None:
                await self._add_staged_mirror(staging_dir)
            seed = await self._commit_on_integration_line("workspace baseline seed")
            await self._run_repo_git(["update-ref", ROOT_SEED_REF, seed])
            integration_head = await self._strip_integration_line(seed, writer_local_pathspecs)
        finally:
            if staging_dir is not None:
                await asyncio.to_thread(shutil.rmtree, staging_dir, ignore_errors=True)
        return seed, integration_head

    async def add_worktree(
        self,
        workspace_path: Path,
        branch: str,
        base_commit: str,
        materialize_from: str | None,
        materialize_pathspecs: Sequence[str],
        claim: str | None,
    ) -> None:
        """托管建区随 worktree add 写入本次意图的锁标识。"""
        lock = ["--lock", "--reason", claim] if claim else []
        await self._run_repo_git(
            ["worktree", "add", "--quiet", *lock, "-b", branch, str(workspace_path), base_commit]
        )
        if materialize_from is not None:
            paths = await self._enumerate_commit_paths(materialize_from, materialize_pathspecs)
            for chunk in _chunked(paths, _CHECKOUT_PATH_CHUNK):
                await self._run_workspace_git(
                    workspace_path, ["checkout", "--quiet", materialize_from, "--", *chunk]
                )

    def _worktree_admin(self, path: Path) -> Path:
        """双向核对工作树指针，禁止经软链接或外部登记定位私有仓。"""
        pointer = path / ".git"
        if path.resolve() != path or pointer.is_symlink() or not pointer.is_file():
            raise WorkspaceRepositoryError(f"工作树指针缺失或被替换：{path}")
        prefix = f"gitdir: {self.repo_dir}/worktrees/"
        raw = pointer.read_text(encoding="utf-8").removesuffix("\n")
        name = raw.removeprefix(prefix)
        if not raw.startswith(prefix) or name in {"", ".", ".."} or "/" in name:
            raise WorkspaceRepositoryError(f"工作树指针不属于私有仓：{path}")
        admin = self.repo_dir / "worktrees" / name
        back = admin / "gitdir"
        if (
            admin.resolve() != admin
            or back.is_symlink()
            or (admin / "commondir").is_symlink()
            or back.read_text().removesuffix("\n") != str(pointer)
            or (admin / "commondir").read_text().strip() != "../.."
        ):
            raise WorkspaceRepositoryError(f"工作树登记不符，保留现场：{path}")
        return admin

    async def unlock_preparation(self, path: Path, claim: str, *, required: bool = False) -> None:
        """只解除本次建区的锁，记新头后中断可重复完成。"""
        lock = self._worktree_admin(path) / "locked"
        if not required and not lock.exists() and not lock.is_symlink():
            return
        if lock.is_symlink() or not lock.is_file() or lock.read_text().strip() != claim:
            raise WorkspaceRepositoryError(f"工作树锁已被替换：{path}")
        await self._run_repo_git(["worktree", "unlock", str(path)])

    async def _registration(self, path: Path) -> dict[str, str]:
        """取私有仓声明的实际检出位置、分支、头与锁。"""
        data = await self._run_repo_git(["worktree", "list", "--porcelain", "-z"])
        records = data.split("\0\0")
        for entry in records:
            if entry.startswith(f"worktree {path}\0"):
                fields = dict(line.partition(" ")[::2] for line in entry.split("\0"))
                branch = fields.get("branch")
                if branch and sum(f"branch {branch}" in item.split("\0") for item in records) != 1:
                    raise WorkspaceRepositoryError(f"分支被多个工作树占用，保留现场：{branch}")
                return fields
        return {}

    async def has_registration(self, path: Path) -> bool:
        """目录不在时仍可能留有独立的 Git 工作树登记。"""
        return bool(await self._registration(path.resolve()))

    async def matches_checkout(self, path: Path, branch: str) -> bool:
        """已释放的作用域不得删掉复用该目录的其他检出。"""
        entry = await self._registration(path.resolve())
        return entry.get("branch") == f"refs/heads/{branch}"

    async def discard_preparation(
        self, path: Path, branch: str, parent_ref: str, base: str, claim: str
    ) -> None:
        """仅撤销本次未登记且无文件变化的建区，引用删除也须匹配刚核对的值。"""
        ref = f"refs/heads/{branch}"
        self._worktree_admin(path)
        entry = await self._registration(path)
        head = await self.resolve_ref(ref)
        if not head or entry.get("HEAD") != head or entry.get("branch") != ref:
            raise WorkspaceRepositoryError(f"建区引用不符，保留现场：{path}")
        if entry.get("locked") != claim:
            raise WorkspaceRepositoryError(f"无法确认工作树归属，保留现场：{path}")
        if head != base:
            # 提交已完成、记录新头前中断。只认本次意图的单亲空提交。
            facts = await self._run_repo_git(["log", "-1", "--format=%P%x00%T%x00%b", head])
            base_tree = (await self._run_repo_git(["rev-parse", f"{base}^{{tree}}"])).strip()
            if facts.strip().split("\0") != [base, base_tree, claim]:
                raise WorkspaceRepositoryError(f"建区历史变动，保留现场：{path}")
        status = await self._run_workspace_git(
            path, ["status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignored"]
        )
        flags = await self._run_workspace_git(path, ["ls-files", "-v", "-z"])
        if status or any(item and not item.startswith("H ") for item in flags.split("\0")):
            raise WorkspaceRepositoryError(f"工作区有改动或无法确认干净，保留现场：{path}")
        if entry != await self._registration(path) or await self.resolve_ref(parent_ref) != base:
            raise WorkspaceRepositoryError(f"工作树登记已变化，保留现场：{path}")
        await self.unlock_preparation(path, claim, required=True)
        await self._run_repo_git(["worktree", "remove", str(path)])
        await self._run_repo_git(["update-ref", "--no-deref", "-d", ref, head])

    async def commit_workspace_state(self, workspace_path: Path, message: str) -> str:
        """全量暂存并提交工作区当前状态，返回提交号。"""
        await self._run_workspace_git(workspace_path, ["add", "-A", "--force"])
        await self._run_workspace_git(
            workspace_path, ["commit", "--quiet", "--allow-empty", "--message", message]
        )
        return (await self._run_workspace_git(workspace_path, ["rev-parse", "HEAD"])).strip()

    async def resolve_ref(self, ref: str) -> str | None:
        """解析完整引用名到提交号；引用不存在返回 None。"""
        if not ref.startswith("refs/"):
            raise WorkspaceRepositoryError(f"须传完整引用名：{ref!r}")
        try:
            return (await self._run_repo_git(["rev-parse", "--verify", "--quiet", ref])).strip()
        except WorkspaceRepositoryError as exc:
            # rev-parse --verify --quiet 仅在引用缺失时退出 1；其余退出码（如仓损坏 128）是真实故障
            if exc.returncode == 1:
                return None
            raise

    async def delete_branch(self, branch: str) -> None:
        """仅删除仍在的指定分支。"""
        if await self.resolve_ref(f"refs/heads/{branch}") is not None:
            await self._run_repo_git(["branch", "-D", branch])

    async def _init_bare_repo(self) -> None:
        """初始化裸私有仓：禁 hooks、关换行归一、HEAD 指向集成线。"""
        await self._run_git(["init", "--quiet", "--bare", str(self.repo_dir)])
        await self._run_repo_git(["config", "core.hooksPath", ""])
        await self._run_repo_git(["config", "core.autocrlf", "false"])
        info_dir = self.repo_dir / "info"
        info_dir.mkdir(parents=True, exist_ok=True)
        # 基线必须逐字节一致：置空 text/filter 属性，压制树内 .gitattributes 的
        # 换行归一与外部 clean 过滤（LFS 等）
        (info_dir / "attributes").write_text("* -text -filter\n", encoding="utf-8")
        await self._run_repo_git(["symbolic-ref", "HEAD", ROOT_INTEGRATION_REF])

    async def _add_root_worktree_state(self) -> None:
        """主趟导入根目录全量状态（含脏文件与未跟踪文件）。"""
        await self._run_repo_git(
            ["add", "-A", "--force", "--", ".", *_BASELINE_EXCLUDE_PATHSPECS],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )

    def _stage_inner_git_mirror(self) -> Path | None:
        """把用户 .git 复制到根检出之外的暂存目录（保留路径名）。"""
        user_git_dir = self.root_dir / ".git"
        # .git 为文件（linked worktree 的 gitdir 指针）时不可镜像，基线不含内部 git 状态
        if not user_git_dir.is_dir():
            return None
        staging_dir = self.tree_dir / "baseline-stage"
        shutil.rmtree(staging_dir, ignore_errors=True)
        shutil.copytree(user_git_dir, staging_dir / INNER_GIT_RESERVED_PATH, symlinks=True)
        return staging_dir

    async def _list_gitlinks(self) -> list[str]:
        """索引里成为 gitlink 的路径（嵌套 git 仓 / 子模块在基线里只是空目录引用）。"""
        out = await self._run_repo_git(
            ["ls-files", "--stage", "-z"], work_tree=self.root_dir, cwd=self.root_dir
        )
        return [
            record.partition("\t")[2] for record in out.split("\0") if record.startswith("160000 ")
        ]

    async def _add_staged_mirror(self, staging_dir: Path) -> None:
        """独立趟把保留路径镜像加进索引（不受主趟排除约束）。"""
        await self._run_repo_git(
            ["add", "--force", "--", INNER_GIT_RESERVED_PATH],
            work_tree=staging_dir,
            cwd=staging_dir,
        )

    async def _commit_on_integration_line(self, message: str) -> str:
        """把当前索引提交到集成线（HEAD 符号引用），返回提交号。"""
        await self._run_repo_git(
            ["commit", "--quiet", "--allow-empty", "--message", message],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )
        return (await self._run_repo_git(["rev-parse", "HEAD"])).strip()

    async def _strip_integration_line(
        self, seed: str, writer_local_pathspecs: Sequence[str]
    ) -> str:
        """自 seed 剥除 writer_local 路径与保留路径后提交集成线头。"""
        strip_paths = await self._list_index_paths(
            [*writer_local_pathspecs, INNER_GIT_RESERVED_PATH]
        )
        if not strip_paths:
            return seed
        payload = "\0".join(strip_paths) + "\0"
        await self._run_repo_git(
            ["update-index", "-z", "--force-remove", "--stdin"],
            work_tree=self.root_dir,
            cwd=self.root_dir,
            stdin_text=payload,
        )
        return await self._commit_on_integration_line("workspace integration line init")

    async def _list_index_paths(self, pathspecs: Sequence[str]) -> list[str]:
        """按路径规格列出当前索引中的文件。"""
        if not pathspecs:
            return []
        out = await self._run_repo_git(
            ["ls-files", "-z", "--", *pathspecs],
            work_tree=self.root_dir,
            cwd=self.root_dir,
        )
        return [path for path in out.split("\0") if path]

    async def _enumerate_commit_paths(self, commit: str, pathspecs: Sequence[str]) -> list[str]:
        """枚举某提交中命中路径规格的文件（临时索引，不动共享索引）。"""
        if not pathspecs:
            return []
        temp_index = self.repo_dir / f"index.enumerate-{uuid.uuid4().hex}"
        try:
            await self._run_repo_git(["read-tree", commit], index_file=temp_index)
            out = await self._run_repo_git(
                ["ls-files", "-z", "--", *pathspecs],
                work_tree=self.root_dir,
                cwd=self.root_dir,
                index_file=temp_index,
            )
        finally:
            temp_index.unlink(missing_ok=True)
        return [path for path in out.split("\0") if path]

    async def _run_repo_git(
        self,
        args: Sequence[str],
        *,
        work_tree: Path | None = None,
        index_file: Path | None = None,
        cwd: Path | None = None,
        stdin_text: str | None = None,
    ) -> str:
        """私有仓级 git 调用（GIT_DIR 固定指向 repo.git）。"""
        return await self._run_git(
            args,
            git_dir=self.repo_dir,
            work_tree=work_tree,
            index_file=index_file,
            cwd=cwd,
            stdin_text=stdin_text,
        )

    async def _run_workspace_git(self, workspace_path: Path, args: Sequence[str]) -> str:
        """作用域工作区内 git 调用（环境不带分离变量，由 .git 指针解析）。"""
        return await self._run_git(args, cwd=workspace_path)
