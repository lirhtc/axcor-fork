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

"""供工作流应用组合的纯版本计算；不依赖文件系统或宿主运行时。"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from workflow_controller.plugin._workspace_versions import WorkspaceVersions, WriterVersion


class IncompleteHistoryError(ValueError):
    """现有事实不足以判断可否重放。"""


@dataclass(frozen=True)
class ReplaySource:
    """保留副本的原始基线与已封存版本。"""

    scope_id: str
    epoch: int
    base: str
    source: str


@dataclass(frozen=True)
class RetractionPlan:
    """应用选择的恢复点、失效副本与有序重放来源。"""

    request_id: str
    expected_head: str
    expected_epoch: int
    restore: str
    invalidated: tuple[tuple[str, int], ...]
    replay: tuple[ReplaySource, ...]


class RetractionPlanner(Protocol):
    """应用私有的同步决策函数。"""

    def __call__(
        self, facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]
    ) -> RetractionPlan: ...


def restore_version(facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]) -> str:
    """有实际发布的目标按公共线选择最早基线，空合入不改变公共头。"""
    if not facts.head or not facts.history or facts.history[-1] != facts.head:
        raise IncompleteHistoryError("公共版本历史缺失")
    published = {item.scope_id for item in facts.publications}
    bases = {base for scope, base in targets if scope in published}
    if not bases.issubset(facts.history):
        raise IncompleteHistoryError("撤回目标基线不在公共历史中")
    return next((version for version in facts.history if version in bases), facts.head)


def first_publications(
    facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]
) -> frozenset[str]:
    """同一副本标识可能多次发布，取各目标最早进入公共线的版本。"""
    wanted = {scope for scope, _ in targets}
    first: dict[str, str] = {}
    for publication in facts.publications:
        if publication.scope_id in wanted:
            first.setdefault(publication.scope_id, publication.version)
    return frozenset(first.values())


def _source(writer: WriterVersion) -> ReplaySource:
    """只允许重放已确定来源的写者。"""
    if not writer.base or not writer.source:
        raise IncompleteHistoryError(f"保留写者分支缺失：{writer.scope_id}")
    return ReplaySource(writer.scope_id, writer.epoch, writer.base, writer.source)


def order_replay(
    facts: WorkspaceVersions, restore: str, invalidated: set[str]
) -> tuple[ReplaySource, ...]:
    """按剩余写者最近一次有效发布的原顺序重放，跳过恢复点前的发布。"""
    after = set(facts.history[facts.history.index(restore) + 1 :])
    latest = {item.scope_id: index for index, item in enumerate(facts.publications)}
    sources: list[ReplaySource] = []
    for writer in facts.writers:
        if writer.scope_id in invalidated or not writer.settled:
            continue
        index = latest.get(writer.scope_id)
        if index is None:
            if writer.empty is not True:
                raise IncompleteHistoryError(
                    f"线上无集成提交但作用域分支带集成路径变更或历史缺失：{writer.scope_id}"
                )
        elif facts.publications[index].version in after:
            sources.append(_source(writer))
    return tuple(sorted(sources, key=lambda item: latest[item.scope_id]))


def select_retraction(
    facts: WorkspaceVersions,
    targets: tuple[tuple[str, str], ...],
    *,
    restore: str,
    pivots: frozenset[str],
) -> RetractionPlan:
    """根据应用选择的恢复点和失效版本生成一次不可分割的操作。"""
    if not facts.head or not targets or len({scope for scope, _ in targets}) != len(targets):
        raise IncompleteHistoryError("公共头或撤回目标无效")
    invalidated: dict[str, int] = {}
    for scope, base in targets:
        writer = facts.writer(scope)
        if not writer or not writer.settled or writer.base != base or writer.empty is None:
            raise IncompleteHistoryError(f"撤回目标的基线或成果缺失：{scope}")
        invalidated[scope] = writer.epoch
    for writer in facts.writers:
        if writer.scope_id in invalidated:
            continue
        if writer.visible is None:
            raise IncompleteHistoryError(f"副本基线缺失：{writer.scope_id}")
        if pivots & writer.visible:
            invalidated[writer.scope_id] = writer.epoch
    replay = order_replay(facts, restore, set(invalidated))
    return RetractionPlan(
        facts.request_id, facts.head, facts.root_epoch, restore, tuple(invalidated.items()), replay
    )


@runtime_checkable
class RetractionPlannerProvider(Protocol):
    """可选的应用扩展，不改变既有 RunDriver 方法。"""

    @property
    def workspace_planner(self) -> RetractionPlanner: ...


def legacy_planner(
    facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]
) -> RetractionPlan:
    """独立使用工作区或旧插件未提供策略时，沿用首次发布判据。"""
    return select_retraction(
        facts,
        targets,
        restore=restore_version(facts, targets),
        pivots=first_publications(facts, targets),
    )
