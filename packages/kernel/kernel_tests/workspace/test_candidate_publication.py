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

"""候选的发布、重发和切换中断。"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.workspace.actions import IntegrateScope, ScopeIntegrated
from workflow_controller.core.workspace.integration import (
    IntegrationCoordinator,
    IntegrationCoordinatorError,
)
from workflow_controller.core.workspace.manager import WorkspaceManagerError
from workflow_controller.core.workspace.oplog import SagaOplog
from workflow_controller.core.workspace.repository import ROOT_INTEGRATION_REF

from ._support import FakeOrchestrator, build_workspace, run_git
from .test_recovery import _CrashSite

if TYPE_CHECKING:
    from workflow_controller.core.workspace.integration import MergeCandidate, WorkspaceTarget


@pytest.mark.parametrize("changed", [True, False], ids=["report", "empty"])
async def test_replay_returns_one_receipt(tmp_path: Path, *, changed: bool) -> None:
    """D2 重发操作时得到相同文件列表和版本，空合入也有回执。"""
    root, _, manager = build_workspace(tmp_path)
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    d = await runner.prepare("d2")
    if changed:
        (Path(d.workspace_path) / "report.md").write_text("report", encoding="utf-8")
    request = IntegrateScope(scope_id="d2", receipt="ok", client_op_id="op")
    first = await manager.integrate_scope(request)
    assert isinstance(first, ScopeIntegrated)
    assert (first.new_parent_head != d.integration_base_commit) is changed
    assert await manager.integrate_scope(request) == first
    assert await manager.current_integration_head() == first.new_parent_head
    assert (root / "report.md").exists() is changed


async def test_outdated_candidate_does_not_replace_external_head(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """在目录检查后推进外部引用，旧候选的条件写入必须失败。"""
    root, repo, manager = build_workspace(tmp_path)
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    d = await runner.prepare("d2")
    path = Path(d.workspace_path)
    (path / "report.md").write_text("report", encoding="utf-8")
    commit, _ = await manager.commit_scope_terminal("d2")
    publish = IntegrationCoordinator._compare_and_swap

    async def race(
        coordinator: IntegrationCoordinator, target: WorkspaceTarget, candidate: MergeCandidate
    ) -> None:
        """注入不同引用。"""
        run_git(["update-ref", ROOT_INTEGRATION_REF, commit], repo.repo_dir)
        await publish(coordinator, target, candidate)

    monkeypatch.setattr(IntegrationCoordinator, "_compare_and_swap", race)
    with pytest.raises(IntegrationCoordinatorError):
        await runner.integrate("d2")
    assert await manager.current_integration_head() == commit
    assert not (root / "report.md").exists()
    with pytest.raises(WorkspaceManagerError, match="核实"):
        await runner.prepare("pending")


@pytest.mark.parametrize("step", ["_compare_and_swap", "finish_checkout"])
async def test_recover_interrupted_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, step: str
) -> None:
    """切换前放弃意图，切换后补检出并重用回执。"""
    site = _CrashSite(tmp_path)
    await site.build()
    key = "node-w2"
    operation = await site.crash_at(
        monkeypatch, IntegrationCoordinator, step, lambda: site.orchestrator.integrate(key)
    )
    path = site.root / "design/w2.md"
    assert not path.exists()
    before = await site.manager.current_integration_head()
    manager, report = await site.rebuild()
    if step == "_compare_and_swap":
        assert report.abandoned_op_ids == [operation.client_op_id]
        assert before == operation.expected_old_head
        assert not path.exists()
    else:
        assert report.completed_op_ids == [operation.client_op_id]
        assert path.read_text(encoding="utf-8") == "from-w2\n"
        result = await manager.integrate_scope(
            IntegrateScope(key, "verified", operation.client_op_id)
        )
        assert isinstance(result, ScopeIntegrated)
        assert result.integrated_paths == ("design/w2.md",)
        assert result.new_parent_head == before
    assert await manager.current_integration_head() == before
    assert not await SagaOplog(site.repository.tree_dir).pending_operations()


async def test_external_file_blocks_recovery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """引用已前进而检出前有人写同一文件时，保留文件与未完成意图。"""
    site = _CrashSite(tmp_path)
    await site.build()
    operation = await site.crash_at(
        monkeypatch,
        IntegrationCoordinator,
        "finish_checkout",
        lambda: site.orchestrator.integrate("node-w2"),
    )
    path = site.root / "design/w2.md"
    path.write_text("outside", encoding="utf-8")
    with pytest.raises(IntegrationCoordinatorError):
        await site.rebuild()
    assert path.read_text(encoding="utf-8") == "outside"
    pending = await SagaOplog(site.repository.tree_dir).pending_operations()
    assert [item.client_op_id for item in pending] == [operation.client_op_id]
