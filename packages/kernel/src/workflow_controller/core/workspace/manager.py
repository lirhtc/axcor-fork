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

"""工作区管理器：作用域工作区的生命周期编排、物化与回收。

建区经私有仓完成检出与物化、记录登记激活，全程走三阶段操作日志；
集成前先落父侧与写者侧的未提交状态，再交集成协调器按两档判定并
入父树；废弃先把换代落账、再物理移除目标及后代工作区；释放把已
集成或已废弃的工作区裁剪掉、分支保留。本模块不直接调 git，一切
git 操作经私有仓与集成协调器。
"""

from __future__ import annotations

__all__ = [
    "CopyRef",
    "PublicRef",
    "RetractTarget",
    "ScopeQuiesceFailedError",
    "WorkspaceManager",
    "WorkspaceManagerError",
]

from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.core.workspace.actions import (
    AbandonScope,
    IntegrateScope,
    IntegrationLineRetracted,
    PrepareScopeWorkspace,
    ScopeAbandoned,
    ScopeIntegrated,
    ScopeIntegrationRejected,
    ScopeWorkspacePrepared,
)
from workflow_controller.core.workspace.backend import GitWorkspaceBackend
from workflow_controller.core.workspace.claims import (
    ClaimRejectedError,
    ClaimsRegistry,
)
from workflow_controller.core.workspace.gate import (
    GateState,
    QuiesceOutcome,
    ScopeGate,
)
from workflow_controller.core.workspace.integration import (
    IntegrationConflict,
    ReplayStep,
    WorkspaceTarget,
)
from workflow_controller.core.workspace.oplog import (
    OperationPhase,
    SagaOperation,
    operation_marker,
)
from workflow_controller.core.workspace.revisions import ChangeRef, WorkspaceRevision
from workflow_controller.core.workspace.scope_tree import (
    INITIAL_EPOCH,
    AbandonedScope,
    ScopeGateState,
    ScopeKind,
    ScopeState,
)
from workflow_controller.core.workspace.versions import WorkspaceVersionReader
from workflow_controller.plugin._lineage import IncompleteHistoryError, legacy_planner

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterable, Mapping, Sequence

    from workflow_controller.core.workspace.backend import WorkspaceBackend
    from workflow_controller.core.workspace.integration import (
        IntegrationCoordinator,
        IntegrationSuccess,
    )
    from workflow_controller.core.workspace.manifest import WorkspaceManifest
    from workflow_controller.core.workspace.oplog import SagaOplog
    from workflow_controller.core.workspace.repository import (
        RootRefs,
        ScopeWorkspace,
        WorkspaceRepository,
    )
    from workflow_controller.core.workspace.scope_tree import ScopeRecord, ScopeTree
    from workflow_controller.plugin._lineage import RetractionPlan, RetractionPlanner
    from workflow_controller.plugin._workspace_versions import WorkspaceVersions

# 后台写进程排空钩子：入参为作用域标识
BackgroundDrainHook = Callable[[str], Awaitable[None]]


@dataclass(frozen=True)
class CopyRef:
    """活动副本的稳定标识，目录名和节点名都不构成引用。"""

    root_scope_id: str
    scope_id: str
    scope_epoch: int


@dataclass(frozen=True)
class PublicRef:
    """公共检出所在的树及其当前代次。"""

    root_scope_id: str
    root_epoch: int


@dataclass(frozen=True)
class RetractTarget:
    """集成线回退的单个撤回目标：作用域与其建区基线提交。"""

    scope_id: str
    base_commit: str


@dataclass(frozen=True)
class _IntegrationParties:
    """集成双方：写者与父记录、集成基线及各自可提交的工作区定位。"""

    record: ScopeRecord
    parent: ScopeRecord
    base_commit: str
    writer_target: WorkspaceTarget
    parent_target: WorkspaceTarget
    root_epoch: int


@dataclass(frozen=True)
class _RetractionPlan:
    """一次集成线回退的失效集与保留者重放序。"""

    invalidated: list[ScopeRecord]
    preserved: list[ReplayStep]
    versions: WorkspaceVersions | None = None


@dataclass(frozen=True)
class _RetractionContext:
    """回退校验通过后的事实：根记录、当前线头、集成序、根检出落点与回退点。"""

    root: ScopeRecord
    head: str
    checkout: Path
    order_pairs: list[tuple[str, str]]
    canonical_targets: list[list[str]]
    retract_commit: str


# 回退波及时须废弃的写者状态：已集成/已释放的成果失效，活动/待集成的基线失效
_INVALIDATABLE_STATES = (
    ScopeState.INTEGRATED,
    ScopeState.RELEASED,
    ScopeState.ACTIVE,
    ScopeState.AWAITING_INTEGRATION,
)
# 线上已有集成成果的写者状态：未被波及时按最晚集成提交定是否重放
_SETTLED_STATES = (ScopeState.INTEGRATED, ScopeState.RELEASED)


def _integration_facts(
    order_pairs: Sequence[tuple[str, str]], target_scope_ids: Iterable[str]
) -> tuple[dict[str, str], dict[str, str]]:
    """自集成序取各作用域的最晚集成提交（重放判据）与各撤回目标的最早集成提交（谱系基准）。"""
    latest: dict[str, str] = {}
    pivots: dict[str, str] = {}
    for scope_id, commit in order_pairs:
        latest[scope_id] = commit
        if scope_id in target_scope_ids:
            pivots.setdefault(scope_id, commit)
    return latest, pivots


def _retract_metadata(context: _RetractionContext, plan: _RetractionPlan) -> dict[str, object]:
    """回退意图的元数据：规范形目标集、回退点、失效集与保留者。"""
    return {
        "targets": context.canonical_targets,
        "target_commit": context.retract_commit,
        "invalidated": [item.scope_id for item in plan.invalidated],
        "preserved": [step.scope_id for step in plan.preserved],
    }


class WorkspaceManagerError(RuntimeError):
    """工作区编排拒绝：状态、代次或能力不满足时显式失败。"""


class ScopeQuiesceFailedError(WorkspaceManagerError):
    """作用域闸门不可静止：操作未执行，按故障收尾。"""


class WorkspaceManager:
    """一棵作用域树的工作区编排入口。"""

    def __init__(
        self,
        *,
        repository: WorkspaceRepository,
        scope_tree: ScopeTree,
        oplog: SagaOplog,
        manifest: WorkspaceManifest,
        integration_coordinator: IntegrationCoordinator,
        drain_background_writers: BackgroundDrainHook | None = None,
        claims_enforce: bool = False,
        backend: WorkspaceBackend | None = None,
    ) -> None:
        """装配编排所需的记录、日志、清单、协调器、排空钩子与 claims 档位。"""
        self._backend = (
            backend
            if backend is not None
            else GitWorkspaceBackend(repository, integration_coordinator, manifest)
        )
        self._tree = scope_tree
        self._oplog = oplog
        self._manifest = manifest
        self._coordinator = integration_coordinator
        self._drain_hook = drain_background_writers
        self._claims = ClaimsRegistry()
        self._claims_enforce = claims_enforce
        self._gates: dict[str, ScopeGate] = {}

    @staticmethod
    def _retract_cached_or_reject(
        existing: SagaOperation,
        *,
        canonical_targets: list[list[str]],
        expected_root_epoch: int,
    ) -> IntegrationLineRetracted:
        """同操作号重放：已收尾按参数一致（规范形目标集）返回原结果，其余显式拒绝。"""
        metadata = existing.metadata
        consistent = (
            existing.op_kind == "retract_integration_line"
            and metadata.get("targets") == canonical_targets
            and existing.root_epoch == expected_root_epoch
        )
        if not consistent:
            raise WorkspaceManagerError(f"操作号已绑定不同的回退请求：{existing.client_op_id}")
        if existing.phase is not OperationPhase.COMMITTED:
            raise WorkspaceManagerError(
                f"回退操作未收尾（{existing.phase.value}），须经崩溃恢复核对后重试"
            )
        payload = existing.result
        if not isinstance(payload, dict):
            raise WorkspaceManagerError(f"已收尾回退缺少结果账：{existing.client_op_id}")
        return IntegrationLineRetracted(
            new_root_head=str(payload["new_root_head"]),
            new_root_epoch=int(payload["new_root_epoch"]),
            target_commit=str(payload["target_commit"]),
            invalidated=tuple((str(i[0]), int(i[1])) for i in payload.get("invalidated", ())),
            preserved=tuple(str(i) for i in payload.get("preserved", ())),
        )

    async def initialize_root(
        self,
        *,
        scope_id: str,
        owner_ref: str | None = None,
        root_workspace_dir: Path | None = None,
    ) -> RootRefs:
        """建立根作用域：导入基线、立根双引用并登记入记录。

        root_workspace_dir 显式指定根检出落点（默认根目录本身）：单会话
        树的原目录须保持基线不动，集成线检出落在树目录内的内部目录。
        """
        refs = await self._backend.initialize()
        await self._tree.create_root_scope(
            scope_id=scope_id,
            owner_ref=owner_ref,
            workspace_ref=(
                root_workspace_dir if root_workspace_dir is not None else self._backend.root_dir
            ).as_posix(),
            scope_base_commit=refs.seed_checkpoint,
            integration_base_commit=refs.integration_head,
        )
        return refs

    async def prepare_scope_workspace(
        self, request: PrepareScopeWorkspace
    ) -> ScopeWorkspacePrepared:
        """建子工作区：父闸门内自父当前头检出、按策略物化并登记激活。"""
        parent, existing = await self._require_preparable_parent(request)
        claims = self._admit_claims(request)
        async with self._quiesced(parent.scope_id):
            prepared = await self._prepare_in_quiesced_parent(
                request, parent=parent, existing=existing
            )
        self._claims.register(request.scope_key, claims)
        return prepared

    async def integrate_scope(
        self, request: IntegrateScope
    ) -> ScopeIntegrated | ScopeIntegrationRejected:
        """串行集成：双侧闸门内先落各自未提交状态，再按两档判定并入父树。"""
        existing = await self._oplog.get(request.client_op_id)
        if existing is not None and existing.phase is not OperationPhase.ABANDONED:
            return await self._replay_integration(request, existing)
        parties = await self._require_integration_parties(request.scope_id)
        async with (
            self._quiesced(parties.record.scope_id),
            self._quiesced(parties.parent.scope_id),
        ):
            return await self._integrate_in_quiesced(request, parties)

    async def _replay_integration(
        self, request: IntegrateScope, operation: SagaOperation
    ) -> ScopeIntegrated:
        """已确认的合入返回原回执，未确认操作必须先恢复。"""
        if (
            operation.op_kind != "integrate_scope"
            or operation.metadata.get("scope_id") != request.scope_id
        ):
            raise WorkspaceManagerError(f"操作号已绑定不同请求：{request.client_op_id}")
        await self._tree.require_scope_epoch(request.scope_id, operation.scope_epoch)
        result = operation.result
        if operation.phase is not OperationPhase.COMMITTED or not isinstance(result, dict):
            raise WorkspaceManagerError(f"合入操作需先核实：{request.client_op_id}")
        return ScopeIntegrated(
            scope_id=request.scope_id,
            parent_scope_id=str(operation.metadata["parent_scope_id"]),
            new_parent_head=str(result["new_parent_head"]),
            integrated_paths=tuple(result["integrated_paths"]),
        )

    async def retract_integration_line(
        self,
        *,
        targets: Sequence[RetractTarget],
        expected_root_epoch: int,
        client_op_id: str,
    ) -> IntegrationLineRetracted:
        """已合并回滚的集成线多目标回退：先校验后 reset，保留者按原集成序重放。

        回退点取线上有集成提交的各目标建区基线在首父链上的最早者——通过
        但未改动文件的目标线上无成果可撤，不参与回退点；目标集全部如此时
        线与根检出不动、root epoch 不推进。逐目标过全部校验条件（在册、
        根直接写者、已集成/已释放、提交在当前线上、是当前集成头的严格祖
        先、区间不含自建路径变更、根检出干净；空集成目标免线位置与区间
        校验），任一不满足即拒绝——根头、根工作树、根代次与记录零变化；
        根检出干净在闸门排空后复核，受理后到达的写入不被 reset 丢弃、
        同样须先经集成落账。失效集 = 目标集 ∪ 基线谱系含任一目标集成提交
        的写者（含基于失效基线的活动写者）；保留者中最晚一条集成提交晚于
        回退点的按原集成序重放（preserved 只列被重放者，空集成与回退点之
        前的保留者不在内）；重放链先在对象库内构造、记新头后再推进引用与
        根检出（落点取根记录的检出引用），根代次只随线动、失效作用域废
        弃随后落账、操作日志落定。
        """
        return await self.retract_with_planner(
            planner=legacy_planner,
            targets=targets,
            expected_root_epoch=expected_root_epoch,
            client_op_id=client_op_id,
        )

    async def retract_with_planner(
        self,
        *,
        planner: RetractionPlanner,
        targets: Sequence[RetractTarget],
        expected_root_epoch: int,
        client_op_id: str,
    ) -> IntegrationLineRetracted:
        """先处理幂等与资源校验，再向纯策略传入只读事实。"""
        root_id = self._tree.root_scope_id
        if root_id is None:
            raise WorkspaceManagerError("作用域树尚未建立根作用域")
        replayed = await self._replayed_retraction(
            targets, expected_root_epoch=expected_root_epoch, client_op_id=client_op_id
        )
        if replayed is not None:
            return replayed
        await self._tree.require_root_epoch(expected_root_epoch)
        context = await self._require_retract_context(targets, root_id)
        if len(targets) == 1:
            facts = await self.read_versions(client_op_id)
            if not facts.matches(client_op_id, expected_root_epoch, context.head):
                raise WorkspaceManagerError("工作区读取结果已失效")
            try:
                selected = planner(
                    facts, tuple((target.scope_id, target.base_commit) for target in targets)
                )
            except IncompleteHistoryError as exc:
                raise WorkspaceManagerError(str(exc)) from exc
            plan = await self._bind_selection(facts, selected, context)
        else:
            plan = await self._plan_retraction(
                [target.scope_id for target in targets], context.order_pairs, context.retract_commit
            )
        return await self._apply_retraction(
            context,
            plan,
            expected_root_epoch=expected_root_epoch,
            client_op_id=client_op_id,
        )

    async def _bind_selection(
        self,
        facts: WorkspaceVersions,
        selected: RetractionPlan,
        context: _RetractionContext,
    ) -> _RetractionPlan:
        """检查策略不能重用旧结果、越过资源边界或用不同版本替代已封存成果。"""
        if (
            not facts.matches(selected.request_id, selected.expected_epoch, selected.expected_head)
            or selected.restore != context.retract_commit
        ):
            raise WorkspaceManagerError("撤回计划与当前工作区版本不符")
        seen: set[str] = set()
        invalidated = []
        for scope_id, epoch in selected.invalidated:
            writer = facts.writer(scope_id)
            if scope_id in seen or not writer or writer.epoch != epoch:
                raise WorkspaceManagerError(f"失效副本无效：{scope_id}")
            invalidated.append(await self._tree.require_scope_epoch(scope_id, epoch))
            seen.add(scope_id)
        if any(scope not in seen for scope, _ in context.canonical_targets):
            raise WorkspaceManagerError("应用计划遗漏撤回目标")
        preserved = []
        for source in selected.replay:
            writer = facts.writer(source.scope_id)
            if (
                source.scope_id in seen
                or not writer
                or not writer.settled
                or (writer.epoch, writer.base, writer.source)
                != (source.epoch, source.base, source.source)
            ):
                raise WorkspaceManagerError(f"重放来源不匹配：{source.scope_id}")
            seen.add(source.scope_id)
            preserved.append(ReplayStep(source.scope_id, source.base, source.source))
        return _RetractionPlan(invalidated, preserved, facts)

    async def commit_scope_terminal(self, scope_id: str) -> tuple[str, str]:
        """闸门内提交作用域未提交状态为终态执行态，返回提交与分支。

        单步 git 提交自身原子，崩溃间隙只产生孤儿提交、无账可错位，
        不入操作日志；检查点行由调用方在其后落账。
        """
        revision = await self.capture_revision(scope_id, message=f"scope {scope_id} terminal state")
        return revision.checkpoint_fields()

    async def commit_scope_state(self, scope_id: str, *, message: str) -> tuple[str, str]:
        """闸门内提交作用域当前文件态：不入检查点的路径不落提交。

        返回提交与分支；检查点行由调用方在其后落账。
        """
        revision = await self.capture_revision(scope_id, message=message)
        return revision.checkpoint_fields()

    async def capture_revision(self, scope_id: str, *, message: str) -> WorkspaceRevision:
        """捕获当前文件版本，保留活动副本供验收继续写入。"""
        record = await self._require_scope(scope_id)
        if record.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域无终态执行态提交")
        if record.state is not ScopeState.ACTIVE:
            raise WorkspaceManagerError(
                f"作用域非活动态不能提交状态：{scope_id}（{record.state.value}）"
            )
        writer_path, branch = self._require_workspace(record)
        writer_target = WorkspaceTarget(path=writer_path, separated_env=False)
        async with self._quiesced(scope_id):
            commit = await self._coordinator.commit_pending_state(
                writer_target,
                exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
                message=message,
            )
        return WorkspaceRevision(scope_id, record.scope_epoch, commit, branch)

    async def abandon_scope(self, request: AbandonScope) -> ScopeAbandoned:
        """废弃作用域及后代：记录各自换代一次并落表，随后移除工作区。

        目标已被同一操作号废弃在预期代次的下一代，说明同一请求在崩溃前
        已经换代、回执未达：按原结果回执，不再换代。操作号不同即他者先行
        废弃，照旧按代次不符拒绝。
        """
        target = await self._require_scope(request.scope_id)
        if target.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域不可废弃")
        replayed = (
            target.state is ScopeState.DISCARDED
            and target.abandon_op_id == request.client_op_id
            and target.scope_epoch == request.expected_scope_epoch + 1
        )
        abandoned = (
            await self._replayed_abandonment(target)
            if replayed
            else await self._abandon_scope_physically(
                await self._tree.require_scope_epoch(
                    request.scope_id, request.expected_scope_epoch
                ),
                abandon_op_id=request.client_op_id,
            )
        )
        return ScopeAbandoned(
            scope_id=request.scope_id,
            new_scope_epoch=abandoned[0].new_scope_epoch,
            abandoned_descendants=tuple(
                (item.scope_id, item.new_scope_epoch) for item in abandoned[1:]
            ),
        )

    async def release_scope(self, scope_id: str) -> ScopeRecord:
        """回收工作区：已集成者记录先转已释放并落表，随后裁剪工作树，分支保留。"""
        record = await self._require_scope(scope_id)
        if record.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域不可释放")
        if record.state not in (ScopeState.INTEGRATED, ScopeState.DISCARDED, ScopeState.RELEASED):
            raise WorkspaceManagerError(
                f"作用域当前状态不可释放：{record.scope_id}（{record.state.value}）"
            )
        if record.state is ScopeState.INTEGRATED:
            record = await self._tree.set_state(scope_id, ScopeState.RELEASED)
        await self._release_workspace_if_present(record)
        self._claims.release(scope_id)
        return record

    async def get_scope(self, scope_id: str) -> ScopeRecord | None:
        """查询作用域记录行。"""
        return await self._tree.get_scope(scope_id)

    async def artifact_directory(self, source: CopyRef | PublicRef, *, caller: str) -> Path:
        """只解析明确指定的来源，不解释插件上下文，也不切换来源。"""
        if self._tree.root_scope_id != source.root_scope_id:
            raise WorkspaceManagerError("产物来源不属于当前工作区树")
        if isinstance(source, PublicRef):
            root = await self._require_scope(source.root_scope_id)
            if root.root_epoch != source.root_epoch or not root.workspace_ref:
                raise WorkspaceManagerError("公共区代次已变化或目录未登记")
            return Path(root.workspace_ref)
        scope = await self._require_scope(source.scope_id)
        if (
            scope.parent_scope_id is None
            or scope.state is not ScopeState.ACTIVE
            or scope.scope_epoch != source.scope_epoch
            or not caller
            or scope.owner_ref != caller
            or not scope.workspace_ref
            or "|" not in scope.workspace_ref
        ):
            raise WorkspaceManagerError(f"产物副本无效或无权读取：{source.scope_id}")
        directory, _ = self._backend.locate(scope.workspace_ref)
        return directory

    def restore_claims(self, scope_id: str, claims: tuple[str, ...]) -> None:
        """崩溃恢复后补登记作用域的声明写路径（出生声明的记录重建）。"""
        if claims:
            self._claims.register(scope_id, claims)

    async def recover_integration(
        self, operation: SagaOperation, actual_head: str
    ) -> dict[str, object]:
        """已证明父引用属本操作，核实目录再补记结果，不重复创建提交。"""
        parent = await self._require_scope(str(operation.metadata["parent_scope_id"]))
        specs = self._manifest.git_diff_restriction_specs()
        await self._coordinator.finish_checkout(
            self._target_for(parent),
            operation.expected_old_head,
            actual_head,
            specs,
        )
        paths = await self._coordinator.changed_paths(
            str(operation.metadata["integration_base_commit"]),
            str(operation.metadata["writer_head"]),
            specs,
        )
        await self.complete_integration_ledger(operation)
        return {"new_parent_head": actual_head, "integrated_paths": paths}

    async def complete_integration_ledger(self, operation: SagaOperation) -> None:
        """集成的崩溃补账：集成已生效的作用域行转已集成。

        只在操作日志按父作用域引用核对通过后调用；行已是已集成或已
        释放即崩溃前已落账，跳过。行与操作对不上（作用域不在记录内、
        代次不符或不在待集成态）显式失败。
        """
        if operation.op_kind != "integrate_scope":
            raise WorkspaceManagerError(f"非集成操作：{operation.client_op_id}")
        scope_id = str(operation.metadata.get("scope_id"))
        record = await self._tree.get_scope(scope_id)
        if record is None or record.scope_epoch != operation.scope_epoch:
            raise WorkspaceManagerError(f"集成操作与作用域账对不上账：{operation.client_op_id}")
        if record.state in (ScopeState.INTEGRATED, ScopeState.RELEASED):
            return
        if record.state is not ScopeState.AWAITING_INTEGRATION:
            raise WorkspaceManagerError(
                f"集成已生效但作用域不在待集成态：{scope_id}（{record.state.value}）"
            )
        self._claims.release(scope_id)
        await self._tree.set_state(scope_id, ScopeState.INTEGRATED)

    async def complete_retraction_ledger(self, operation: SagaOperation) -> None:
        """集成线回退的崩溃补账：根检出重同步、根代次推进与失效废弃按已生效事实补齐。

        只在引用推进确认后调用（操作处于已写阶段）；各步幂等——根代
        次已推进到目标值或失效作用域已废弃时跳过，收尾结果按操作账
        重建。引用推进与根检出同步是两步，崩溃可能停在「引用已新、
        检出仍旧」的中间态：补账先把检出幂等重同步到已生效新头再补
        账，否则下一次根侧状态提交会把旧线内容当未提交变化落回线上，
        静默撤销回退。
        """
        if operation.op_kind != "retract_integration_line":
            raise WorkspaceManagerError(f"非集成线回退操作：{operation.client_op_id}")
        new_head = operation.actual_new_head
        if new_head is None:
            raise WorkspaceManagerError(f"回退操作未记实际新头：{operation.client_op_id}")
        root_id = self._tree.root_scope_id
        if root_id is None:
            raise WorkspaceManagerError(f"作用域树尚未建立根作用域：{operation.client_op_id}")
        root_checkout = self._target_for(await self._require_scope(root_id)).path
        await self._coordinator.publish_retraction(
            root_checkout,
            operation.expected_old_head,
            new_head,
            self._manifest.git_diff_restriction_specs(),
            recovering=True,
        )
        # 线未动（已记新头即旧头）的回退不推进根代次；根行已是推进后的代次即已补账
        line_moved = new_head != operation.expected_old_head
        if line_moved:
            current = self._tree.current_root_epoch
            if current == operation.root_epoch:
                await self._tree.advance_root_epoch(expected_root_epoch=operation.root_epoch)
            elif current != operation.root_epoch + 1:
                raise WorkspaceManagerError(
                    f"根代次与回退操作对不上账：{operation.client_op_id}（current={current}）"
                )
        # 收尾结果须列全失效集：编排层按回执里的作用域清单落失效账，重放时读的就是它
        abandoned: list[tuple[str, int]] = []
        for scope_id in operation.metadata.get("invalidated", ()):
            record = await self._tree.get_scope(str(scope_id))
            if record is None:
                continue  # 不在记录内
            if record.state is ScopeState.DISCARDED:
                abandoned.append((record.scope_id, record.scope_epoch))  # 崩溃前已废弃过
                continue
            items = await self._abandon_scope_physically(record)
            for item in items:
                abandoned.append((item.scope_id, item.new_scope_epoch))
        await self._oplog.commit(
            operation.client_op_id,
            result={
                "new_root_head": new_head,
                "new_root_epoch": operation.root_epoch + 1 if line_moved else operation.root_epoch,
                "target_commit": operation.metadata.get("target_commit"),
                "invalidated": abandoned,
                "preserved": list(operation.metadata.get("preserved", ())),
            },
        )

    async def list_scopes(self) -> list[ScopeRecord]:
        """全部作用域记录行（根起深度优先）。"""
        return await self._tree.list_all_scopes()

    async def read_versions(self, request_id: str) -> WorkspaceVersions:
        """供应用在同步决策以外获取一次完整公共版本视图。"""
        reader = WorkspaceVersionReader(
            self._tree, self._backend, self._coordinator, self._manifest
        )
        return await reader.read(request_id)

    async def current_integration_head(self) -> str | None:
        """当前集成线头；引用缺失返回 None。"""
        return await self._backend.current_head()

    async def _require_preparable_parent(
        self, request: PrepareScopeWorkspace
    ) -> tuple[ScopeRecord, ScopeRecord | None]:
        """建区前置校验：父作用域须活动、标识未被非废弃作用域占用；返回父记录与同键旧记录。"""
        parent = await self._require_scope(request.parent_scope_id)
        if request.spec.inherit_from is not None:
            raise WorkspaceManagerError("继承绑定建区尚未开放：先经检查点记录解析")
        if request.spec.scope_kind is ScopeKind.ROOT:
            raise WorkspaceManagerError("根作用域须经初始化建立")
        if parent.state is not ScopeState.ACTIVE:
            raise WorkspaceManagerError(
                f"父作用域非活动态不能建子：{parent.scope_id}（{parent.state.value}）"
            )
        existing = await self._tree.get_scope(request.scope_key)
        if existing is not None and existing.state is not ScopeState.DISCARDED:
            raise WorkspaceManagerError(f"作用域标识已被占用：{request.scope_key}")
        return parent, existing

    def _admit_claims(self, request: PrepareScopeWorkspace) -> tuple[str, ...]:
        """建区前的 claims 冲突检查：开启强制且与他者冲突即拒绝；返回本次声明。"""
        claims = tuple(request.spec.claims)
        if claims and self._claims_enforce:
            conflicts = self._claims.conflicts_for(request.scope_key, claims)
            if conflicts:
                raise ClaimRejectedError(request.scope_key, claims, conflicts)
        return claims

    async def _prepare_in_quiesced_parent(
        self,
        request: PrepareScopeWorkspace,
        *,
        parent: ScopeRecord,
        existing: ScopeRecord | None,
    ) -> ScopeWorkspacePrepared:
        """父闸门内的建区段：落意图、建工作区、登记记录，随后收尾操作日志。"""
        epoch = existing.scope_epoch if existing is not None else INITIAL_EPOCH
        workspace_scope_key = f"{request.scope_key}-e{epoch}" if epoch > 1 else request.scope_key
        base = await self._prepare_base(request, parent)
        await self._oplog.begin(
            client_op_id=request.client_op_id,
            op_kind="prepare_scope_workspace",
            expected_old_head=base,
            scope_epoch=parent.scope_epoch,
            root_epoch=parent.root_epoch,
            metadata={
                "scope_id": request.scope_key,
                "parent_scope_id": parent.scope_id,
                "branch": self._backend.copy_key(workspace_scope_key),
            },
        )
        workspace = await self._create_workspace_guarded(
            workspace_scope_key=workspace_scope_key,
            base=base,
            from_root=parent.scope_kind is ScopeKind.ROOT,
            client_op_id=request.client_op_id,
            workspace_dir=request.workspace_dir,
        )
        await self._oplog.record_new_head(request.client_op_id, workspace.base_commit)
        record = await self._register_prepared_scope(
            request, parent=parent, existing=existing, workspace=workspace, base=base
        )
        await self._oplog.commit(
            request.client_op_id,
            result={"scope_base_commit": workspace.base_commit, "branch": workspace.branch},
        )
        return ScopeWorkspacePrepared(
            scope_id=record.scope_id,
            scope_epoch=record.scope_epoch,
            base_commit=workspace.base_commit,
            integration_base_commit=base,
            workspace_path=workspace.path.as_posix(),
        )

    async def _prepare_base(self, request: PrepareScopeWorkspace, parent: ScopeRecord) -> str:
        """建区基线与物化来源：根下自集成线头建区并自 seed 物化，作用域下先落父侧未提交状态。"""
        if parent.scope_kind is ScopeKind.ROOT:
            base = await self._backend.current_head()
            if base is None:
                raise WorkspaceManagerError("集成线缺少根引用")
            return base
        base = await self._coordinator.commit_pending_state(
            self._target_for(parent),
            exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
            message=f"parent state before preparing {request.scope_key}",
        )
        return base

    async def _register_prepared_scope(
        self,
        request: PrepareScopeWorkspace,
        *,
        parent: ScopeRecord,
        existing: ScopeRecord | None,
        workspace: ScopeWorkspace,
        base: str,
    ) -> ScopeRecord:
        """建区落账：同键重建走代次尝试、首次建区先建记录行，随后登记工作区引用并激活。"""
        workspace_ref = self._backend.reference(workspace)
        if existing is not None:
            await self._tree.begin_attempt(
                request.scope_key,
                workspace_ref=workspace_ref,
                scope_base_commit=workspace.base_commit,
                integration_base_commit=base,
            )
        else:
            await self._tree.create_child_scope(
                scope_id=request.scope_key,
                parent_scope_id=parent.scope_id,
                scope_kind=request.spec.scope_kind,
                integration_base_commit=base,
                owner_ref=request.spec.owner_ref,
            )
        return await self._tree.activate_scope(
            request.scope_key,
            workspace_ref=workspace_ref,
            scope_base_commit=workspace.base_commit,
        )

    async def _require_integration_parties(self, scope_id: str) -> _IntegrationParties:
        """集成前置校验：活动作用域先转待集成，核对父引用、集成基线、根代次谱系与双侧工作区定位。"""
        record = await self._require_scope(scope_id)
        if record.state is ScopeState.ACTIVE:
            record = await self._tree.set_state(record.scope_id, ScopeState.AWAITING_INTEGRATION)
        if record.state is not ScopeState.AWAITING_INTEGRATION:
            raise WorkspaceManagerError(
                f"作用域不在待集成态：{record.scope_id}（{record.state.value}）"
            )
        if record.parent_scope_id is None or record.integration_base_commit is None:
            raise WorkspaceManagerError(f"作用域缺少父引用或集成基线：{record.scope_id}")
        parent = await self._require_scope(record.parent_scope_id)
        # 集成线回退推进了 root_epoch 时，若写者建区基线仍是当前集成头的祖先，
        # 说明其谱系未被撤回波及，照常以原基线放行；否则仍按旧根代次拒绝
        if record.root_epoch != self._tree.current_root_epoch:
            root_head = await self._backend.current_head()
            if parent.scope_kind is not ScopeKind.ROOT or not await self._coordinator.is_ancestor(
                record.integration_base_commit, root_head
            ):
                await self._tree.require_baseline_current(record.scope_id)
        writer_path, _writer_branch = self._require_workspace(record)
        return _IntegrationParties(
            record=record,
            parent=parent,
            base_commit=record.integration_base_commit,
            writer_target=WorkspaceTarget(path=writer_path, separated_env=False),
            parent_target=self._target_for(parent),
            root_epoch=self._tree.current_root_epoch,
        )

    async def _integrate_in_quiesced(
        self, request: IntegrateScope, parties: _IntegrationParties
    ) -> ScopeIntegrated | ScopeIntegrationRejected:
        """双侧闸门内的集成段：落双侧未提交状态与意图，按协调器结果转冲突回执或落账收尾。"""
        record, parent = parties.record, parties.parent

        async def verify_generation() -> None:
            """同一根代次和两侧副本才能应用候选。"""
            await self._tree.require_root_epoch(parties.root_epoch)
            await self._tree.require_scope_epoch(record.scope_id, record.scope_epoch)
            await self._tree.require_scope_epoch(parent.scope_id, parent.scope_epoch)

        await verify_generation()
        change = await self._seal(parties)
        parent_head = await self._coordinator.commit_pending_state(
            parties.parent_target,
            exclude_pathspecs=self._parent_state_exclude_pathspecs(parent),
            message=f"parent state before integrating {record.scope_id}",
        )
        await self._oplog.begin(
            client_op_id=request.client_op_id,
            op_kind="integrate_scope",
            expected_old_head=parent_head,
            scope_epoch=change.scope_epoch,
            root_epoch=parties.root_epoch,
            metadata={**change.log_fields(), "parent_scope_id": parent.scope_id},
        )
        outcome = await self._coordinator.integrate_writer(
            before_publish=verify_generation,
            writer_scope_id=change.scope_id,
            parent_scope_id=parent.scope_id,
            base_commit=change.base_commit,
            writer_head=change.writer_head,
            parent_head=parent_head,
            parent_target=parties.parent_target,
            merge_pathspecs=self._manifest.git_diff_restriction_specs(),
            commit_message=(
                f"integrate {record.scope_id}\n\n{operation_marker(request.client_op_id)}"
            ),
        )
        if isinstance(outcome, IntegrationConflict):
            return await self._reject_integration(request, parties, conflict=outcome)
        return await self._accept_integration(request, parties, outcome=outcome)

    async def _seal(self, parties: _IntegrationParties) -> ChangeRef:
        """双侧静止后封存验收结果，保留写者创建时的公共版本。"""
        record = await self._tree.require_scope_epoch(
            parties.record.scope_id, parties.record.scope_epoch
        )
        if record.state is not ScopeState.AWAITING_INTEGRATION:
            raise WorkspaceManagerError(f"作用域不在待集成态：{record.scope_id}")
        writer_head = await self._coordinator.commit_pending_state(
            parties.writer_target,
            exclude_pathspecs=self._manifest.git_scope_commit_exclude_specs(),
            message=f"scope {parties.record.scope_id} terminal state",
        )
        return ChangeRef(record.scope_id, record.scope_epoch, parties.base_commit, writer_head)

    async def _reject_integration(
        self,
        request: IntegrateScope,
        parties: _IntegrationParties,
        *,
        conflict: IntegrationConflict,
    ) -> ScopeIntegrationRejected:
        """集成冲突：写者转冲突态、放弃意图并释放 claims，返回拒绝回执。"""
        record = parties.record
        await self._tree.set_state(record.scope_id, ScopeState.CONFLICTED)
        await self._oplog.abandon(request.client_op_id)
        self._claims.release(record.scope_id)
        return ScopeIntegrationRejected(
            scope_id=record.scope_id,
            parent_scope_id=parties.parent.scope_id,
            conflict=conflict,
        )

    async def _accept_integration(
        self,
        request: IntegrateScope,
        parties: _IntegrationParties,
        *,
        outcome: IntegrationSuccess,
    ) -> ScopeIntegrated:
        """集成成功：记新头、写者转已集成、释放 claims 并收尾操作日志。"""
        record = parties.record
        await self._oplog.record_new_head(request.client_op_id, outcome.new_head)
        await self._tree.set_state(record.scope_id, ScopeState.INTEGRATED)
        self._claims.release(record.scope_id)
        await self._oplog.commit(
            request.client_op_id,
            result={
                "new_parent_head": outcome.new_head,
                "integrated_paths": list(outcome.integrated_paths),
            },
        )
        return ScopeIntegrated(
            scope_id=record.scope_id,
            parent_scope_id=parties.parent.scope_id,
            new_parent_head=outcome.new_head,
            integrated_paths=outcome.integrated_paths,
        )

    async def _replayed_retraction(
        self,
        targets: Sequence[RetractTarget],
        *,
        expected_root_epoch: int,
        client_op_id: str,
    ) -> IntegrationLineRetracted | None:
        """撤回输入校验与同操作号重放：目标集非法即拒绝；同号已有未放弃的意图时按其结果回执或拒绝，否则返回 None。"""
        if not targets:
            raise WorkspaceManagerError("撤回目标集为空（非法输入）")
        scope_ids = [target.scope_id for target in targets]
        if len(set(scope_ids)) != len(scope_ids):
            raise WorkspaceManagerError("撤回目标集含重复作用域（非法输入）")
        existing = await self._oplog.get(client_op_id)
        if existing is None or existing.phase is OperationPhase.ABANDONED:
            # 已放弃的意图未生效：同号同参重开为新尝试，不按缓存回执
            return None
        canonical = sorted([target.scope_id, target.base_commit] for target in targets)
        return self._retract_cached_or_reject(
            existing,
            canonical_targets=canonical,
            expected_root_epoch=expected_root_epoch,
        )

    async def _require_retract_context(
        self, targets: Sequence[RetractTarget], root_id: str
    ) -> _RetractionContext:
        """回退校验（全部只读）：解析线事实、核对根检出干净、逐目标校验并定回退点。"""
        current_head = await self._backend.current_head()
        if current_head is None:
            raise WorkspaceManagerError("集成线引用缺失，无法回退")
        # 线事实一次解析共享：集成序（含各作用域的集成提交）与首父链
        order_pairs = await self._coordinator.line_integration_order(current_head)
        line_chain = await self._coordinator.first_parent_commits(current_head)
        line_integrated_scopes = {scope_id for scope_id, _commit in order_pairs}
        root = await self._require_scope(root_id)
        root_checkout = self._target_for(root).path
        await self._require_root_checkout_clean(root_checkout)
        for target in targets:
            await self._validate_retract_target(
                target, current_head, line_chain, line_integrated_scopes
            )
        return _RetractionContext(
            root=root,
            head=current_head,
            checkout=root_checkout,
            order_pairs=order_pairs,
            canonical_targets=sorted([target.scope_id, target.base_commit] for target in targets),
            retract_commit=await self._resolve_retract_commit(
                targets, line_integrated_scopes, current_head
            ),
        )

    async def _resolve_retract_commit(
        self, targets: Sequence[RetractTarget], integrated_scopes: set[str], current_head: str
    ) -> str:
        """回退点：线上有集成提交的各目标建区基线在首父链上的最早者；目标集全为空集成时即当前头。"""
        retract_bases = [
            target.base_commit for target in targets if target.scope_id in integrated_scopes
        ]
        if not retract_bases:
            return current_head
        earliest = await self._coordinator.earliest_line_commit(current_head, retract_bases)
        if earliest is None:
            raise WorkspaceManagerError("撤回目标不在当前集成线上，无法定回退点")
        return earliest

    async def _require_root_checkout_clean(self, checkout: Path) -> None:
        """根检出在集成线路径面上须无未提交变化，否则拒绝回退。"""
        if not await self._coordinator.root_status_clean(
            checkout, self._manifest.git_line_commit_exclude_specs()
        ):
            raise WorkspaceManagerError("根检出存在未提交变化，先经集成落账再回退")

    async def _validate_retract_target(
        self,
        target: RetractTarget,
        current_head: str,
        line_chain: set[str],
        line_integrated_scopes: set[str],
    ) -> None:
        """单个撤回目标校验：在册、属当前集成线、是当前头祖先、区间无自建变更。

        全部为只读判定——任一不满足时本次回退零改动（校验先于闸门与
        一切落账）。通过但未改动文件的目标在集成线上没有集成提交，免
        线位置与区间校验（其建区基线不作为回退点）。
        """
        target_scope_id = target.scope_id
        target_commit = target.base_commit
        record = await self._require_scope(target_scope_id)
        if record.parent_scope_id != self._tree.root_scope_id:
            raise WorkspaceManagerError(f"回退目标必须是集成线的直接写者：{target_scope_id}")
        if record.state not in (ScopeState.INTEGRATED, ScopeState.RELEASED):
            raise WorkspaceManagerError(
                f"回退目标未集成：{target_scope_id}（{record.state.value}）"
            )
        if not await self._coordinator.commit_exists(target_commit):
            raise WorkspaceManagerError(f"回退目标提交不存在于私有仓：{target_commit}")
        if target_scope_id not in line_integrated_scopes:
            # 线上无集成提交按空集成处理，须以分支事实核对（防解析错位）
            await self._verify_empty_integration(record)
            return
        if target_commit not in line_chain:
            raise WorkspaceManagerError(f"回退目标不属于当前集成线：{target_commit}")
        if target_commit == current_head or not await self._coordinator.is_ancestor(
            target_commit, current_head
        ):
            raise WorkspaceManagerError(f"回退目标不是当前集成头的（严格）祖先：{target_commit}")
        dirty_paths = await self._coordinator.changed_paths(
            target_commit,
            current_head,
            self._manifest.git_writer_local_specs(),
        )
        if dirty_paths:
            raise WorkspaceManagerError(
                f"回退区间含自建路径变更，拒绝回退：{sorted(dirty_paths)[:5]}"
            )

    async def _apply_retraction(
        self,
        context: _RetractionContext,
        plan: _RetractionPlan,
        *,
        expected_root_epoch: int,
        client_op_id: str,
    ) -> IntegrationLineRetracted:
        """根闸门内执行回退：复核后落意图，构造新线并推进引用与根检出，推进根代次，废弃失效集后收尾。"""
        async with AsyncExitStack() as gates:
            if plan.versions is not None:
                for writer in plan.invalidated:
                    for child in reversed(await self._tree.list_descendants(writer.scope_id)):
                        if child.state in (ScopeState.ACTIVE, ScopeState.AWAITING_INTEGRATION):
                            await gates.enter_async_context(self._quiesced(child.scope_id))
                    await gates.enter_async_context(self._quiesced(writer.scope_id))
            await gates.enter_async_context(self._quiesced(context.root.scope_id))
            if plan.versions is not None and plan.versions != await self.read_versions(
                client_op_id
            ):
                raise WorkspaceManagerError("写者静止后工作区版本已变化")
            await self._recheck_in_gate(
                context.checkout, head=context.head, expected_root_epoch=expected_root_epoch
            )
            await self._oplog.begin(
                client_op_id=client_op_id,
                op_kind="retract_integration_line",
                expected_old_head=context.head,
                scope_epoch=context.root.scope_epoch,
                root_epoch=expected_root_epoch,
                metadata=_retract_metadata(context, plan),
            )
            new_head = await self._build_retracted_line(context, plan, client_op_id=client_op_id)
            try:
                await self._recheck_in_gate(
                    context.checkout, head=context.head, expected_root_epoch=expected_root_epoch
                )
            except Exception:
                await self._oplog.abandon(client_op_id)
                raise
            await self._oplog.record_new_head(client_op_id, new_head)
            await self._coordinator.publish_retraction(
                context.checkout,
                context.head,
                new_head,
                self._manifest.git_diff_restriction_specs(),
            )
            new_root_epoch = await self._advance_epoch_after_retract(
                new_head, context.head, expected_root_epoch=expected_root_epoch
            )
            abandoned = await self._abandon_invalidated(plan.invalidated)
            result = IntegrationLineRetracted(
                new_root_head=new_head,
                new_root_epoch=new_root_epoch,
                target_commit=context.retract_commit,
                invalidated=tuple(abandoned),
                preserved=tuple(step.scope_id for step in plan.preserved),
            )
            await self._oplog.commit(
                client_op_id,
                result={
                    "new_root_head": new_head,
                    "new_root_epoch": new_root_epoch,
                    "target_commit": context.retract_commit,
                    "invalidated": abandoned,
                    "preserved": list(result.preserved),
                },
            )
        return result

    async def _recheck_in_gate(
        self, checkout: Path, *, head: str, expected_root_epoch: int
    ) -> None:
        """闸门内复核：头与根代次仍与校验时一致、根检出在排空后仍干净，否则拒绝。"""
        if await self._backend.current_head() != head:
            raise WorkspaceManagerError("集成头在受理后发生变化，回退拒绝（分叉）")
        await self._tree.require_root_epoch(expected_root_epoch)
        # 根检出干净在排空后复核：排空只等后台写者到达可暂停点，其已
        # 写内容留在盘上，reset 会直接丢弃——受理与进闸之间到达的写
        # 入同样须先经集成落账
        await self._require_root_checkout_clean(checkout)

    async def _build_retracted_line(
        self, context: _RetractionContext, plan: _RetractionPlan, *, client_op_id: str
    ) -> str:
        """在对象库内构造回退后的新线；失败即放弃意图后上抛，同操作号可重试。"""
        try:
            return await self._coordinator.retract_line_to(
                target_commit=context.retract_commit,
                replay=plan.preserved,
                merge_pathspecs=self._manifest.git_diff_restriction_specs(),
                client_op_id=client_op_id,
            )
        except Exception:
            # 新线只在对象库内构造、引用未动：意图当场放弃，同操作号可重试；
            # 留着 prepared 意图会让重试被「未完成」挡到下次深度恢复
            await self._oplog.abandon(client_op_id)
            raise

    async def _advance_epoch_after_retract(
        self, new_head: str, old_head: str, *, expected_root_epoch: int
    ) -> int:
        """根代次只随线动：线未动（目标集全为空集成）时不推进，活动写者基线仍属当前代次、集成不被旧代次拒绝。"""
        if new_head == old_head:
            return expected_root_epoch
        return await self._tree.advance_root_epoch(expected_root_epoch=expected_root_epoch)

    async def _abandon_invalidated(self, records: Sequence[ScopeRecord]) -> list[tuple[str, int]]:
        """逐个物理废弃失效作用域，返回 (作用域, 新代次) 清单。"""
        abandoned: list[tuple[str, int]] = []
        for record in records:
            for item in await self._abandon_scope_physically(record):
                abandoned.append((item.scope_id, item.new_scope_epoch))
        return abandoned

    async def _plan_retraction(
        self,
        target_scope_ids: Sequence[str],
        order_pairs: Sequence[tuple[str, str]],
        retract_commit: str,
    ) -> _RetractionPlan:
        """失效集计算（谱系判据）与保留者重放序解析。

        谱系基准是各撤回目标的集成提交（其成果进入集成线的那个提交，自
        线历史解析，同目标多次集成取最早），不是回退点——回退点只定线
        回退到哪。已集成写者的建区基线祖先链含任一目标集成提交即失效重
        跑；不含则保留，重放判据取其最晚一条集成提交（同目标多次集成、
        回退点居中时最早一条不代表线上现状）——最晚集成提交严格晚于回
        退点的按原集成序重放，其余（回退点之前的集成、线上无集成提交的
        空集成）原样保留不重放；基于失效基线的活动写者一并废弃。
        """
        root_id = self._tree.root_scope_id or ""
        target_set = set(target_scope_ids)
        invalidated: list[ScopeRecord] = []
        preserved: list[ReplayStep] = []
        order = {scope_id: index for index, (scope_id, _commit) in enumerate(order_pairs)}
        latest_integrations, pivots = _integration_facts(order_pairs, target_set)
        for record in await self._tree.list_all_scopes():
            if record.parent_scope_id != root_id or record.scope_id in target_set:
                continue
            if record.scope_kind is not ScopeKind.MAIN_WRITER:
                continue
            base = record.integration_base_commit or ""
            consumed = bool(base) and await self._consumed_by_any_target(pivots.values(), base)
            if consumed and record.state in _INVALIDATABLE_STATES:
                invalidated.append(record)
            elif record.state in _SETTLED_STATES:
                # 保留者只需重放被回退撤下的集成：最晚集成提交不晚于
                # 回退点的（历史原样在线）不重放；线上无集成提交的空
                # 集成保留者原样保留
                step = await self._retained_replay_step(record, latest_integrations, retract_commit)
                if step is not None:
                    preserved.append(step)
        target_records = [await self._require_scope(scope_id) for scope_id in target_scope_ids]
        preserved.sort(key=lambda step: order[step.scope_id])
        return _RetractionPlan(
            invalidated=[*target_records, *invalidated],
            preserved=preserved,
        )

    async def _retained_replay_step(
        self,
        record: ScopeRecord,
        latest_integrations: Mapping[str, str],
        retract_commit: str,
    ) -> ReplayStep | None:
        """未被波及的已集成写者是否需要重放：线上无集成提交的核对确为空集成，最晚集成提交不晚于回退点的原样保留。"""
        integration = latest_integrations.get(record.scope_id)
        if integration is None:
            await self._verify_empty_integration(record)
            return None
        if await self._coordinator.is_ancestor(integration, retract_commit):
            return None
        return await self._replay_step(record)

    async def _consumed_by_any_target(self, pivots: Iterable[str], base_commit: str) -> bool:
        """基线谱系是否含任一撤回目标的集成提交（谱系判据）。"""
        for pivot in pivots:
            if await self._coordinator.is_ancestor(pivot, base_commit):
                return True
        return False

    async def _verify_empty_integration(self, record: ScopeRecord) -> None:
        """核对线上无集成提交的作用域确为空集成。

        集成序解析依赖提交信息前缀；分支对建区基线仍带集成路径变更而
        线上无集成提交时说明解析错位，显式拒绝而非静默按空集成跳过。
        """
        if not record.workspace_ref or not record.integration_base_commit:
            raise WorkspaceManagerError(f"作用域缺少工作区或基线引用：{record.scope_id}")
        head = await self._backend.source_head(record.workspace_ref)
        if head is None:
            raise WorkspaceManagerError(f"作用域分支缺失，无法核对空集成：{record.scope_id}")
        changed = await self._coordinator.changed_paths(
            record.integration_base_commit,
            head,
            self._manifest.git_diff_restriction_specs(),
        )
        if changed:
            raise WorkspaceManagerError(
                f"线上无集成提交但作用域分支带集成路径变更：{record.scope_id}"
            )

    async def _replay_step(self, record: ScopeRecord) -> ReplayStep:
        """把一个保留写者解析为重放步：分支头存在且在册可解析。"""
        if not record.workspace_ref:
            raise WorkspaceManagerError(f"保留写者缺少工作区引用：{record.scope_id}")
        head = await self._backend.source_head(record.workspace_ref)
        if head is None:
            _, branch = self._backend.locate(record.workspace_ref)
            raise WorkspaceManagerError(
                f"保留写者分支缺失，对不上账：{record.scope_id}（{branch}）"
            )
        return ReplayStep(
            scope_id=record.scope_id,
            base_commit=record.integration_base_commit or "",
            head_commit=head,
        )

    async def _replayed_abandonment(self, target: ScopeRecord) -> list[AbandonedScope]:
        """废弃请求重放的回执素材：目标与已废弃的后代各取当前代次。"""
        abandoned = [AbandonedScope(scope_id=target.scope_id, new_scope_epoch=target.scope_epoch)]
        abandoned.extend(
            AbandonedScope(scope_id=record.scope_id, new_scope_epoch=record.scope_epoch)
            for record in await self._tree.list_descendants(target.scope_id)
            if record.state is ScopeState.DISCARDED
        )
        return abandoned

    async def _abandon_scope_physically(
        self, target: ScopeRecord, *, abandon_op_id: str | None = None
    ) -> list[AbandonedScope]:
        """记录各自换代一次并落表，随后才移除目标及后代工作区。"""
        abandoned = await self._tree.abandon_scope(
            target.scope_id, expected_scope_epoch=target.scope_epoch, abandon_op_id=abandon_op_id
        )
        for item in abandoned:
            self._claims.release(item.scope_id)
        for record in (target, *await self._tree.list_descendants(target.scope_id)):
            await self._release_workspace_if_present(record)
        return abandoned

    async def _release_workspace_if_present(self, record: ScopeRecord) -> None:
        """作用域的工作区仍在盘则移除（分支保留）；没有工作区引用则跳过。"""
        if record.workspace_ref is None:
            return
        await self._backend.release(record.workspace_ref)

    async def _create_workspace_guarded(
        self,
        *,
        workspace_scope_key: str,
        base: str,
        from_root: bool,
        client_op_id: str,
        workspace_dir: Path | None = None,
    ) -> ScopeWorkspace:
        """建区失败即清理半成品工作区与本次创建的分支并放弃操作意图，异常原样上抛。"""
        try:
            return await self._backend.materialize(
                workspace_scope_key,
                base=base,
                from_root=from_root,
                directory=workspace_dir,
            )
        except Exception:
            await self._oplog.abandon(client_op_id)
            raise

    @asynccontextmanager
    async def _quiesced(self, scope_id: str) -> AsyncIterator[None]:
        """作用域闸门内的操作段：静止失败或需延迟时复位后上抛。"""
        for pending in await self._oplog.pending_operations():
            if pending.op_kind == "integrate_scope" and scope_id in (
                pending.metadata.get("scope_id"),
                pending.metadata.get("parent_scope_id"),
            ):
                raise WorkspaceManagerError(f"合入操作需先核实：{pending.client_op_id}")
        gate = self._gates.get(scope_id)
        if gate is None:
            gate = ScopeGate()
            self._gates[scope_id] = gate
        await self._tree.set_gate_state(scope_id, ScopeGateState.QUIESCING)
        gate.begin_quiescing()
        outcome = await gate.quiesce(
            lambda: self._drain_background_writers(scope_id),
            parent_blocked_on_result=False,
        )
        if outcome is not QuiesceOutcome.QUIESCED:
            if gate.state is not GateState.RUNNING:
                gate.resume_running()
            await self._tree.set_gate_state(scope_id, ScopeGateState.RUNNING)
            raise ScopeQuiesceFailedError(
                f"作用域闸门未能静止，操作未执行：{scope_id}（{outcome.value}）"
            )
        await self._tree.set_gate_state(scope_id, ScopeGateState.QUIESCED)
        try:
            yield
        finally:
            gate.resume_running()
            # 废弃换代时记录已经回到 RUNNING，不能再次迁移。
            current = await self._require_scope(scope_id)
            if current.gate_state is not ScopeGateState.RUNNING:
                await self._tree.set_gate_state(scope_id, ScopeGateState.RUNNING)

    async def _drain_background_writers(self, scope_id: str) -> None:
        """无注入钩子时视为无后台写进程。"""
        if self._drain_hook is not None:
            await self._drain_hook(scope_id)

    def _target_for(self, record: ScopeRecord) -> WorkspaceTarget:
        """把记录行转为可提交的 git 工作区定位（根检出按记录引用落点）。"""
        if record.scope_kind is ScopeKind.ROOT:
            path = Path(record.workspace_ref) if record.workspace_ref else self._backend.root_dir
            return WorkspaceTarget(path=path, separated_env=True)
        path, _branch = self._require_workspace(record)
        return WorkspaceTarget(path=path, separated_env=False)

    def _parent_state_exclude_pathspecs(self, parent: ScopeRecord) -> tuple[str, ...]:
        """父侧状态提交的排除规格：根检出排除一切非集成线路径，作用域
        工作区排除一切不入检查点的路径；用户仓与托管目录由协调器固定
        排除。
        """
        if parent.scope_kind is ScopeKind.ROOT:
            return self._manifest.git_line_commit_exclude_specs()
        return self._manifest.git_scope_commit_exclude_specs()

    def _require_workspace(self, record: ScopeRecord) -> tuple[Path, str]:
        """解析作用域的工作区路径与分支；缺失即报错。"""
        if record.workspace_ref is None:
            raise WorkspaceManagerError(f"作用域没有工作区引用：{record.scope_id}")
        return self._backend.locate(record.workspace_ref)

    async def _require_scope(self, scope_id: str) -> ScopeRecord:
        """取作用域记录行；不存在即报错。"""
        record = await self._tree.get_scope(scope_id)
        if record is None:
            raise WorkspaceManagerError(f"作用域不存在：{scope_id}")
        return record
