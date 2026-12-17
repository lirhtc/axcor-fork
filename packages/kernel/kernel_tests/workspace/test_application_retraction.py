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

"""应用计划的版本检查、幂等与成果复用。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from workflow_controller.core.workspace.manager import RetractTarget, WorkspaceManagerError
from workflow_controller.plugin._lineage import legacy_planner

from .test_retraction import _LineageSite

if TYPE_CHECKING:
    from pathlib import Path

    from workflow_controller.plugin._lineage import RetractionPlan
    from workflow_controller.plugin._workspace_versions import WorkspaceVersions


async def test_plan_once_then_reuse_result(tmp_path: Path) -> None:
    """单目标使用应用的保留顺序。重发原操作既不重算也不重放。"""
    site = _LineageSite(tmp_path)
    await site.build()
    plans = []

    def planner(facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]) -> RetractionPlan:
        """只记录接受到的不可变输入。"""
        plans.append(facts)
        return legacy_planner(facts, targets)

    result = await site.manager.retract_with_planner(
        planner=planner,
        targets=(RetractTarget("node-a", site.bases["node-a"]),),
        expected_root_epoch=1,
        client_op_id="retract-1",
    )
    assert result == await site.retract_a()
    assert len(plans) == 1
    assert result.new_root_epoch == 2
    assert result.preserved == ("node-b",)
    assert not (site.root / "design/a.md").exists()
    assert (site.root / "design/b.md").read_text(encoding="utf-8") == "from-b\n"
    assert not (site.root / "design/d.md").exists()


@pytest.mark.parametrize("field", ["request_id", "expected_head", "source"])
async def test_stale_plan_rejected_before_switch(tmp_path: Path, field: str) -> None:
    """另一请求、旧头或错误重放来源均不能改动文件。"""
    site = _LineageSite(tmp_path)
    await site.build()
    before = await site.manager.read_versions("view")

    def planner(facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]) -> RetractionPlan:
        """伪造上次调用的版本。"""
        plan = legacy_planner(facts, targets)
        if field == "source":
            return replace(plan, replay=(replace(plan.replay[0], source="stale"),))
        return replace(plan, **{field: "stale"})

    with pytest.raises(WorkspaceManagerError, match=r"版本不符|来源不匹配"):
        await site.manager.retract_with_planner(
            planner=planner,
            targets=(RetractTarget("node-a", site.bases["node-a"]),),
            expected_root_epoch=1,
            client_op_id="current",
        )
    assert before == await site.manager.read_versions("view")
    assert (site.root / "design/d.md").exists()
