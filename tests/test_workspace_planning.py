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
async def test_observed_plans_without_publishing(tmp_path: Path, scene: str) -> None:
    """复用原实现对照过的恢复点、失效顺序与保留来源，计算全程不落盘。"""
    site = _LineageSite(tmp_path)
    names = await _history(site, scene)
    targets = tuple((name, site.bases[name]) for name in names)
    facts = await site.manager.read_versions("compare")
    candidate = GraphRollbackPlanner()(facts, targets)
    assert candidate.restore == site.bases["a"]
    dependent = scene in ("downstream", "batch")
    expected = ("a", "b", "d") if dependent else ("a", "d")
    if scene == "empty":
        # E 虽然没有发布文件，但其创建基线包含 A。
        expected = ("a", "e", "d")
    assert candidate.invalidated == tuple((name, 1) for name in expected)
    if dependent:
        assert candidate.replay == ()
    else:
        writer = facts.writer("b")
        assert writer and writer.source
        assert [(item.scope_id, item.base, item.source) for item in candidate.replay] == [
            ("b", site.bases["b"], writer.source)
        ]
    assert facts == await site.manager.read_versions("compare")
    with pytest.raises(IncompleteHistoryError):
        GraphRollbackPlanner()(replace(facts, history=()), targets)
