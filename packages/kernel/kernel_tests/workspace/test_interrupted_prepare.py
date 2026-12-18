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

"""中断建区只回收能证明归属、引用和内容均未变化的半成品。"""

from __future__ import annotations

import asyncio
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from workflow_controller.core.checkpoints import CheckpointStore
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workspace.actions import (
    AbandonScope,
    PrepareScopeWorkspace,
    ScopeWorkspaceSpec,
)
from workflow_controller.core.workspace.git_adapter import GitWorkspace
from workflow_controller.core.workspace.oplog import OperationPhase, SagaOplog
from workflow_controller.core.workspace.recovery import WorkspaceRecoveryError
from workflow_controller.core.workspace.repository import (
    ROOT_INTEGRATION_REF,
    WorkspaceRepositoryError,
)
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeState
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime
from workflow_controller.plugin.workspace import WorkspaceTreeConfig

from ._support import run_git


def _tree(root: Path) -> WorkspaceTreeRuntime:
    """同一临时项目的新树实例。"""
    return WorkspaceTreeRuntime(
        WorkspaceTreeConfig(root_dir=str(root)), "run", CheckpointStore(root.parent / "events.db")
    )


def _prepare(key="a", directory=None):
    """固定动作号便于验证原请求重试。"""
    return PrepareScopeWorkspace(
        "run-root",
        key,
        ScopeWorkspaceSpec(ScopeKind.MAIN_WRITER),
        f"prepare-{key}",
        workspace_dir=directory,
    )


async def _site(tmp_path):
    """先建独立兄弟，保留未提交的成员产物。"""
    store = RunStore(tmp_path / "events.db")
    await store.list_runs()
    store.close()
    root = tmp_path / "root"
    root.mkdir()
    (root / ".gitignore").write_text("*.tmp\n")
    (root / "file").write_text("original")
    tree = _tree(root)
    await tree.initialize()
    ready = await tree.manager.prepare_scope_workspace(_prepare("b"))
    (Path(ready.workspace_path) / "result").write_text("keep")
    return tree, ready


_CRASH = """
import asyncio, os, signal, sys
from pathlib import Path
from workflow_controller.core.checkpoints import CheckpointStore
from workflow_controller.core.workspace.actions import PrepareScopeWorkspace, ScopeWorkspaceSpec
from workflow_controller.core.workspace.scope_tree import ScopeKind
from workflow_controller.core.workspace.tree_runtime import WorkspaceTreeRuntime
from workflow_controller.plugin.workspace import WorkspaceTreeConfig

async def crash(*args):
    '''在 Git 检出后终止子进程。'''
    os.kill(os.getpid(), signal.SIGKILL)

async def main():
    '''重开已有树并执行真实建区。'''
    root = Path(sys.argv[1])
    tree = WorkspaceTreeRuntime(
        WorkspaceTreeConfig(root_dir=str(root)), 'run', CheckpointStore(root.parent / 'events.db')
    )
    await tree.initialize(existing_only=True)
    tree.repository.commit_workspace_state = crash
    await tree.manager.prepare_scope_workspace(
        PrepareScopeWorkspace('run-root', 'a', ScopeWorkspaceSpec(ScopeKind.MAIN_WRITER), 'prepare-a')
    )
asyncio.run(main())
"""


@pytest.mark.parametrize("when", ["checkout", "before_record", "kill", "cancel_recovery"])
async def test_prepare_after_worktree_add_can_retry(tmp_path, monkeypatch, when):
    """在真实 worktree add 之后取消或杀死独立子进程，核对并重试同键。"""
    tree, sibling = await _site(tmp_path)
    repo = tree.repository
    path = repo.workspace_dir_for("a")
    if when in {"kill", "cancel_recovery"}:
        tree.close()
        child = subprocess.run(
            [sys.executable, "-c", _CRASH, str(repo.root_dir)],
            cwd=tmp_path,
            capture_output=True,
            timeout=15,
        )
        assert child.returncode == -signal.SIGKILL, child.stderr
        assert path.is_dir() and await repo.resolve_ref("refs/heads/scope/a")
        assert (await SagaOplog(repo.tree_dir).get("prepare-a")).phase is OperationPhase.PREPARED
    else:

        async def interrupt(*args):
            """取消发生时工作区和分支已经建立。"""
            assert path.is_dir() and await repo.resolve_ref("refs/heads/scope/a")
            raise asyncio.CancelledError

        if when == "checkout":
            monkeypatch.setattr(repo, "commit_workspace_state", interrupt)
        else:
            monkeypatch.setattr(tree.oplog, "record_new_head", interrupt)
        with pytest.raises(asyncio.CancelledError):
            await tree.manager.prepare_scope_workspace(_prepare())
        assert not path.exists() and not await repo.resolve_ref("refs/heads/scope/a")
        tree.close()

    if when == "cancel_recovery":
        await _cancel_after_unlock(repo.root_dir, monkeypatch)

    tree = _tree(repo.root_dir)
    try:
        await tree.initialize(existing_only=True)
        assert not path.exists() and not await repo.resolve_ref("refs/heads/scope/a")
        assert (await tree.oplog.get("prepare-a")).phase is OperationPhase.ABANDONED
        assert (await tree.manager.prepare_scope_workspace(_prepare())).scope_epoch == 1
        assert (Path(sibling.workspace_path) / "result").read_text() == "keep"
        assert await repo.resolve_ref("refs/heads/scope/b") == sibling.base_commit
    finally:
        tree.close()


async def _cancel_after_unlock(root, monkeypatch):
    """第二次启动刚解除工作树锁即取消，第三次启动仍须可以重试。"""
    unlocked, release = asyncio.Event(), asyncio.Event()
    unlock = GitWorkspace.unlock_preparation

    async def hold(*args, **kwargs):
        """停在已解锁但尚未移除工作树的窗口。"""
        await unlock(*args, **kwargs)
        unlocked.set()
        await release.wait()

    tree = _tree(root)
    with monkeypatch.context() as patch:
        patch.setattr(GitWorkspace, "unlock_preparation", hold)
        task = asyncio.create_task(tree.initialize(existing_only=True))
        try:
            async with asyncio.timeout(10):
                await unlocked.wait()
                task.cancel()
                release.set()
                with pytest.raises(asyncio.CancelledError):
                    await task
        finally:
            release.set()
            tree.close()


@pytest.mark.parametrize(
    "change",
    [
        "tracked",
        "ignored",
        "untracked",
        "foreign",
        "fork",
        "external",
        "parent",
        "occupied",
    ],
)
async def test_ambiguous_prepare_is_left_intact(tmp_path, monkeypatch, change):
    """未确认的残留、分叉和外部目录不得因意图未落账被删除。"""
    tree, sibling = await _site(tmp_path)
    repo = tree.repository
    external = tmp_path / "outside" if change == "external" else None
    request = _prepare(directory=external)
    path = external or repo.workspace_dir_for("a")

    class Crash(BaseException):
        """进程消失，跳过进程内清理。"""

    async def crash(*args):
        """在已建区未提交时留下现场。"""
        raise Crash

    monkeypatch.setattr(repo, "commit_workspace_state", crash)
    with pytest.raises(Crash):
        await tree.manager.prepare_scope_workspace(request)
    if change == "occupied":
        head = await repo.resolve_ref("refs/heads/scope/a")
        await tree.scope_tree.create_child_scope(
            scope_id="resident",
            parent_scope_id=tree.root_scope_id,
            scope_kind=ScopeKind.MAIN_WRITER,
            integration_base_commit=head,
        )
        await tree.scope_tree.activate_scope(
            "resident",
            workspace_ref=f"{path}|scope/a",
            scope_base_commit=head,
        )
        await tree.scope_tree.set_state("resident", ScopeState.AWAITING_INTEGRATION)
    tree.close()
    if change in {"tracked", "ignored", "untracked"}:
        file = {"tracked": "file", "ignored": "draft.tmp", "untracked": "extra"}[change]
        (path / file).write_text("keep")
    elif change == "foreign":
        run_git(["worktree", "unlock", str(path)], repo.repo_dir)
    elif change == "fork":
        run_git(["commit", "--allow-empty", "-m", "unrelated"], path)
    elif change == "parent":
        head = await repo.resolve_ref(ROOT_INTEGRATION_REF)
        fork = run_git(
            ["commit-tree", f"{head}^{{tree}}", "-p", head, "-m", "[client-op:prepare-a]"],
            repo.repo_dir,
        ).strip()
        run_git(["update-ref", ROOT_INTEGRATION_REF, fork], repo.repo_dir)
    ref = await repo.resolve_ref("refs/heads/scope/a")
    parent = await repo.resolve_ref(ROOT_INTEGRATION_REF)
    before = {f.name: f.read_bytes() for f in path.iterdir() if f.is_file()}
    reopened = _tree(repo.root_dir)
    try:
        with pytest.raises(WorkspaceRecoveryError):
            await reopened.initialize(existing_only=True)
        assert (await reopened.oplog.get("prepare-a")).phase is OperationPhase.PREPARED
        assert await repo.resolve_ref("refs/heads/scope/a") == ref
        assert await repo.resolve_ref(ROOT_INTEGRATION_REF) == parent
        assert before == {f.name: f.read_bytes() for f in path.iterdir() if f.is_file()}
        assert (Path(sibling.workspace_path) / "result").read_text() == "keep"
    finally:
        reopened.close()


@pytest.mark.parametrize("branch_only", [True, False])
async def test_existing_workspace_is_not_a_failed_attempt(tmp_path, branch_only):
    """提前占用的同名目录和分支不进入新意图，更不能在失败时被删。"""
    tree, sibling = await _site(tmp_path)
    repo = tree.repository
    try:
        workspace = await repo.create_scope_workspace(
            "a", base_commit=sibling.integration_base_commit
        )
        if branch_only:
            run_git(["worktree", "remove", str(workspace.path)], repo.repo_dir)
        else:
            (workspace.path / "local").write_text("unrelated")
        with pytest.raises(WorkspaceRepositoryError):
            await tree.manager.prepare_scope_workspace(_prepare())
        assert await tree.oplog.get("prepare-a") is None
        if not branch_only:
            assert (workspace.path / "local").read_text() == "unrelated"
        assert await repo.resolve_ref("refs/heads/scope/a") == workspace.base_commit
    finally:
        tree.close()


async def test_pre_lock_intent_without_resources_can_retry(tmp_path):
    """升级前意图没有创建凭据，无工作树和分支时仍能按原号重试。"""
    tree, sibling = await _site(tmp_path)
    repo = tree.repository
    await tree.oplog.begin(
        client_op_id="prepare-a",
        op_kind="prepare_scope_workspace",
        expected_old_head=sibling.integration_base_commit,
        scope_epoch=1,
        root_epoch=1,
        metadata={"scope_id": "a", "parent_scope_id": tree.root_scope_id, "branch": "scope/a"},
    )
    tree.close()
    reopened = _tree(repo.root_dir)
    try:
        await reopened.initialize(existing_only=True)
        assert (await reopened.oplog.get("prepare-a")).phase is OperationPhase.ABANDONED
        assert (await reopened.manager.prepare_scope_workspace(_prepare())).scope_id == "a"
        assert (await reopened.oplog.get("prepare-a")).metadata["managed"] is True
    finally:
        reopened.close()


async def test_retired_path_with_another_checkout_keeps_its_data(tmp_path):
    """旧行指向已被其他分支复用的目录，重启时不能按旧行强删。"""
    tree, sibling = await _site(tmp_path)
    repo = tree.repository
    old = await tree.manager.prepare_scope_workspace(_prepare())
    await tree.manager.abandon_scope(AbandonScope("a", 1, "drop"))
    replacement = await repo.create_scope_workspace(
        "another",
        base_commit=sibling.integration_base_commit,
        workspace_dir=Path(old.workspace_path),
    )
    (replacement.path / "draft").write_text("keep")
    tree.close()
    reopened = _tree(repo.root_dir)
    try:
        with pytest.raises(WorkspaceRecoveryError, match="分支不符"):
            await reopened.initialize(existing_only=True)
        assert (replacement.path / "draft").read_text() == "keep"
        assert await repo.resolve_ref("refs/heads/scope/another") == replacement.base_commit
    finally:
        reopened.close()
