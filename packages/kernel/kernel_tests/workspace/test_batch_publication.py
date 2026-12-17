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

"""批量应用计划的写入次数与覆盖检查。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.workspace.integration import IntegrationCoordinator
from workflow_controller.core.workspace.manager import RetractTarget, WorkspaceManagerError
from workflow_controller.plugin._lineage import legacy_planner

from .test_retraction import _LineageSite

if TYPE_CHECKING:
    from pathlib import Path

    from workflow_controller.core.workspace.integration import MergeCandidate, WorkspaceTarget
    from workflow_controller.plugin._lineage import RetractionPlan
    from workflow_controller.plugin._workspace_versions import WorkspaceVersions


@pytest.mark.parametrize("empty_only", [False, True], ids=["mixed", "empty-only"])
async def test_one_request_one_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, empty_only: bool
) -> None:
    """批量混合只切换一次，两个空目标不切换；交换顺序重发读原回执。"""
    site = _LineageSite(tmp_path)
    await site.build_empty_integration_scene()
    await site.prepare("second-empty")
    await site.integrate("second-empty")
    original = IntegrationCoordinator._compare_and_swap
    published = []

    async def count(
        coordinator: IntegrationCoordinator, target: WorkspaceTarget, candidate: MergeCandidate
    ) -> None:
        """记录实际更新引用的步骤。"""
        published.append(candidate.candidate_head)
        await original(coordinator, target, candidate)

    monkeypatch.setattr(IntegrationCoordinator, "_compare_and_swap", count)
    names = ("node-empty", "second-empty" if empty_only else "node-a")
    targets = tuple(RetractTarget(key, site.bases[key]) for key in names)
    before = await site.manager.current_integration_head()
    result = await site.manager.retract_integration_line(
        targets=targets,
        expected_root_epoch=1,
        client_op_id="batch",
    )
    assert result == await site.manager.retract_integration_line(
        targets=targets[::-1],
        expected_root_epoch=1,
        client_op_id="batch",
    )
    assert published == ([] if empty_only else [result.new_root_head])
    assert (result.new_root_head == before) is empty_only
    assert result.new_root_epoch == (1 if empty_only else 2)
    assert (site.root / "design/a.md").exists() is empty_only
    assert (site.root / "design/c.md").exists()


async def test_incomplete_batch_cannot_drop_a_survivor(tmp_path: Path) -> None:
    """计划遗漏未撤回的成果时禁止切换。"""
    site = _LineageSite(tmp_path)
    await site.build_empty_integration_scene()
    facts = await site.manager.read_versions("before")

    def omit(facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]) -> RetractionPlan:
        """模拟异常策略误删重放项。"""
        return replace(legacy_planner(facts, targets), replay=())

    with pytest.raises(WorkspaceManagerError, match="遗漏已发布成果"):
        await site.manager.retract_with_planner(
            planner=omit,
            targets=tuple(RetractTarget(key, site.bases[key]) for key in ("node-a", "node-empty")),
            expected_root_epoch=1,
            client_op_id="partial",
        )
    assert facts == await site.manager.read_versions("before")
    assert (site.root / "design/a.md").exists()
    assert (site.root / "design/c.md").exists()
