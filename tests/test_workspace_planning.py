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

"""宿主读版本，实际图策略只计算，两个包只在本集成用例中相遇。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

import pytest

from packages.kernel.kernel_tests.workspace.test_retraction import _LineageSite
from workflow_controller.core.workspace.manager import RetractTarget
from workflow_controller.plugin._lineage import IncompleteHistoryError
from workflow_controller.plugins.graph.driver.workspace_plan import GraphRollbackPlanner

if TYPE_CHECKING:
    from pathlib import Path


async def _history(site: _LineageSite, scene: str) -> tuple[str, ...]:
    """构造五种真实发布次序。"""
    await site.orchestrator.bootstrap_root()

    async def prepare(scope: str, filename: str) -> None:
        """各自写入独立文件。"""
        path = await site.prepare(scope)
        (path / filename).write_text(scope, encoding="utf-8")

    await prepare("a", "a")
    if scene != "downstream":
        await prepare("b", "b")
    if scene == "repeat":
        await site.integrate("b")
        await site.orchestrator.abandon("b", 1)
        await prepare("b", "b2")
    await site.integrate("a")
    if scene == "downstream":
        await prepare("b", "b")
    await site.integrate("b")
    if scene == "empty":
        await site.prepare("e")
        await site.integrate("e")
    await prepare("d", "d")
    return ("a", "b") if scene == "batch" else ("a",)


@pytest.mark.parametrize("scene", ["siblings", "downstream", "repeat", "empty", "batch"])
async def test_compare_plans_without_publishing(tmp_path: Path, scene: str) -> None:
    """同一历史上对照恢复点、失效顺序、保留来源，两个计算均不落盘。"""
    site = _LineageSite(tmp_path)
    names = await _history(site, scene)
    targets = tuple((name, site.bases[name]) for name in names)
    facts = await site.manager.read_versions("compare")
    expected = await site.manager._require_retract_context(
        [RetractTarget(*target) for target in targets],
        site.orchestrator.root_scope_id,
    )
    original = await site.manager._plan_retraction(
        names, expected.order_pairs, expected.retract_commit
    )
    candidate = GraphRollbackPlanner()(facts, targets)
    assert candidate.restore == expected.retract_commit
    assert candidate.invalidated == tuple(
        (item.scope_id, item.scope_epoch) for item in original.invalidated
    )
    assert [(item.scope_id, item.base, item.source) for item in candidate.replay] == [
        (item.scope_id, item.base_commit, item.head_commit) for item in original.preserved
    ]
    assert facts == await site.manager.read_versions("compare")
    with pytest.raises(IncompleteHistoryError):
        GraphRollbackPlanner()(replace(facts, history=()), targets)
