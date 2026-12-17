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

"""终态提交与验收提交独立读取。"""

from __future__ import annotations

from pathlib import Path

from workflow_controller.core.workspace.actions import ScopeIntegrated
from workflow_controller.core.workspace.manifest import WorkspaceManifest
from workflow_controller.core.workspace.oplog import SagaOplog

from ._support import FakeOrchestrator, build_workspace, run_git


async def test_report_created_after_terminal(tmp_path: Path) -> None:
    """D2 的终态不含报告，验收后用原基线发布报告。"""
    root, repo, manager = build_workspace(tmp_path)
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    d = await runner.prepare("d2")
    path = Path(d.workspace_path)
    (path / "answer.md").write_text("42", encoding="utf-8")
    commit, branch = await manager.commit_scope_terminal("d2")
    assert branch == repo.scope_branch_for("d2")
    (path / "report.md").write_text("ok", encoding="utf-8")
    assert await manager.current_integration_head() == d.integration_base_commit
    result = await runner.integrate("d2")
    assert isinstance(result, ScopeIntegrated)
    assert set(result.integrated_paths) == {"answer.md", "report.md"}
    assert (root / "report.md").read_text(encoding="utf-8") == "ok"
    paths = run_git(["ls-tree", "-r", "--name-only", commit], repo.repo_dir).splitlines()
    assert "answer.md" in paths and "report.md" not in paths
    operation = await SagaOplog(repo.tree_dir).get("fake-integrate-2")
    assert operation and operation.metadata["integration_base_commit"] == d.integration_base_commit
    assert operation.metadata["writer_head"] != commit


async def test_failed_verification_and_local_only(tmp_path: Path) -> None:
    """失败的副本可以直接放弃；仅有本地文件的验收成功且不前进。"""
    root, _, manager = build_workspace(
        tmp_path, manifest=WorkspaceManifest(writer_local=("local/**",))
    )
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    failed = await runner.prepare("failed")
    (Path(failed.workspace_path) / "result.md").write_text("bad", encoding="utf-8")
    await manager.commit_scope_terminal("failed")
    await runner.abandon("failed", failed.scope_epoch)
    assert not (root / "result.md").exists()
    local = await runner.prepare("local")
    directory = Path(local.workspace_path) / "local"
    directory.mkdir()
    (directory / "debug.log").write_text("private", encoding="utf-8")
    await manager.commit_scope_terminal("local")
    result = await runner.integrate("local")
    assert isinstance(result, ScopeIntegrated)
    assert result.integrated_paths == ()
    assert result.new_parent_head == failed.integration_base_commit
    assert not (root / "local").exists()
