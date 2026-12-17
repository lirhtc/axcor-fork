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

"""工作区只读查询的历史含义与失效条件。"""

from __future__ import annotations

from pathlib import Path

import pytest

from workflow_controller.core.workspace.backend import GitWorkspaceBackend
from workflow_controller.core.workspace.versions import StaleWorkspaceVersionsError

from ._support import FakeOrchestrator, build_workspace, run_git


async def test_birth_version_and_merge_parent_are_distinct(tmp_path: Path) -> None:
    """B 与 A 同基线，B 发布时却已有 A，D 从两者的成果出发。"""
    _, repo, manager = build_workspace(tmp_path)
    runner = FakeOrchestrator(manager)
    await runner.bootstrap_root()
    a, b = await runner.prepare("a"), await runner.prepare("b")
    for prepared in (a, b):
        (Path(prepared.workspace_path) / prepared.scope_id).write_text("x", encoding="utf-8")
        await runner.integrate(prepared.scope_id)
    d = await runner.prepare("d")
    facts = await manager.read_versions("request")
    first, second = facts.publications
    assert second.previous == first.version
    writer_b, writer_d = facts.writer("b"), facts.writer("d")
    assert writer_b and writer_d
    assert writer_b.base == first.previous == a.integration_base_commit
    assert writer_b.includes(first.version) is False
    assert writer_d.base == d.integration_base_commit == second.version
    assert writer_d.includes(first.version) is True
    assert not facts.matches("new", facts.root_epoch, facts.head)
    assert not facts.matches("request", facts.root_epoch + 1, facts.head)
    assert not facts.matches("request", facts.root_epoch, first.version)
    await runner.release("b")
    run_git(["branch", "-D", repo.scope_branch_for("b")], repo.repo_dir)
    unknown = (await manager.read_versions("new")).writer("b")
    assert unknown and unknown.source is None and unknown.empty is None


async def test_changed_head_rejects_late_facts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """查询尚未完成时公共头变化，整份视图作废。"""
    _, _, manager = build_workspace(tmp_path)
    await FakeOrchestrator(manager).bootstrap_root()
    head = await manager.current_integration_head()
    reads = iter([head, None])

    async def moved(_backend: GitWorkspaceBackend) -> str | None:
        """模拟第二次观察到不同引用。"""
        return next(reads)

    monkeypatch.setattr(GitWorkspaceBackend, "current_head", moved)
    with pytest.raises(StaleWorkspaceVersionsError):
        await manager.read_versions("late")
