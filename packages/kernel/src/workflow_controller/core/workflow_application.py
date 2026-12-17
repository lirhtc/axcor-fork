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

"""应用层拥有格式选择、程序打包和启动顺序。"""

from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Protocol, runtime_checkable

from workflow_controller.core.run_coordinator_helpers import LoopState
from workflow_controller.core.runs import RunStatus
from workflow_controller.core.workflow_decisions import DecisionStore
from workflow_controller.plugin.run_driver import (
    EmitEvent,
    ProcessExit,
    RunOccupiedError,
    StartProcess,
    StartSession,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from workflow_controller.core.control_leases import ControlLeases
    from workflow_controller.core.program_store import ProgramStore
    from workflow_controller.core.resource_groups import ResourceGroupManager
    from workflow_controller.core.run_coordinator_helpers import RunConfig
    from workflow_controller.core.runs import RunRecord, RunStore
    from workflow_controller.core.workflow_adoption import Adoption
    from workflow_controller.core.workflow_store import WorkflowStore
    from workflow_controller.plugin.run_driver import RunDriver, RunDriverFactory


@runtime_checkable
class PendingAware(Protocol):
    """引擎按应用已提交的待办恢复相位。"""

    def restore_pending(self, actions: list) -> None: ...


class WorkflowController:
    """默认应用只使用启动时允许的工厂。"""

    def __init__(
        self, store: RunStore, factories: Mapping[str, RunDriverFactory], spawn: Callable[..., Any]
    ) -> None:
        self.decisions = DecisionStore(store.db_path)
        self.store = store
        self.formats = MappingProxyType(dict(factories))
        self.spawn = spawn

    async def take_over(
        self,
        run_id: str,
        actor: str,
        *,
        leases: ControlLeases,
        workflows: WorkflowStore,
        programs: ProgramStore,
        groups: ResourceGroupManager,
        members: Callable,
        restore: Callable,
    ) -> Adoption:
        """Recover an existing run only after the new controller has reconciled its state."""
        lease = await asyncio.to_thread(leases.claim, run_id, actor)
        groups.pause_admission(run_id)
        state = await workflows.adopt(leases, lease)
        if state.blocked:
            return state
        run = await self.store.get(run_id)
        factory = self.formats.get(run.format)
        if factory is None:
            state.blocked = "missing factory"
            return state
        try:
            await asyncio.to_thread(programs.load, run_id)
            roster = await members(run_id)
            driver = await restore(run.format, factory.restore, run, state.snapshot, list(roster))
        except Exception:
            state.blocked = "program or driver unavailable"
            return state
        if await asyncio.to_thread(state.activate):
            with state.using():
                groups.open_admission(run_id)
                self.spawn(
                    run_id,
                    run.format,
                    driver,
                    max_parallel=run.max_parallel,
                    session_ids=[item.session_id for item in roster],
                )
        return state

    async def consume(self, rt: Any, step: Callable, defer: Callable) -> None:
        """一个运行由同一任务依次消费控制、操作和成员通知。"""
        rt.durable = (
            await asyncio.to_thread(self.decisions.bind, rt.run_id, "legacy") == "application"
        )
        if rt.durable:
            pending = await asyncio.to_thread(self.decisions.pending, rt.run_id)
            if pending and isinstance(rt.driver, PendingAware):
                await asyncio.to_thread(
                    rt.driver.restore_pending, [action for _, action in pending]
                )
            for key, action in pending:
                rt.command_keys[id(action)] = key
                defer(rt, action)
        first = True
        carried = []
        state = LoopState.BOOTING
        while state is not LoopState.EXITED and not rt.poisoned:
            state, first, carried, finished = await step(rt, state, first, carried)
            if finished:
                return

    async def decide(self, rt: Any, notes: list, world: Any, call: Callable) -> list:
        """旧驱动仍由原有界线程池同步决定。"""
        actions = await call(rt, "decide", world, notes)
        if rt.durable and not rt.terminal_accepted:
            track = getattr(self.formats[rt.format], "persist_process", None)
            starts = [
                action
                for action in actions
                if isinstance(action, StartSession)
                or (isinstance(action, StartProcess) and track and track(action.context))
            ]
            # 驱动首轮可能只发布进度。客户端看到事件时必须已有恢复快照。
            if starts or notes or any(isinstance(action, EmitEvent) for action in actions):
                snapshot = await call(rt, "snapshot")
                completed = tuple(
                    rt.process_commands.pop(n.proc_id)
                    for n in notes
                    if isinstance(n, ProcessExit) and n.proc_id in rt.process_commands
                )
                keys = await asyncio.to_thread(
                    self.decisions.commit, rt.run_id, snapshot, len(notes), starts, completed
                )
                for action, key in zip(starts, keys, strict=True):
                    rt.command_keys[id(action)] = key
        return actions

    async def start(
        self, config: RunConfig, program_path: Path | str, freeze: Callable[[str, Path], Path]
    ) -> RunRecord:
        """组与程序绑定成功后才触发原来的运行任务。"""
        run, fmt, driver = await prepare_workflow_run(
            self.store, self.formats, freeze, config, program_path
        )
        path = (
            "application"
            if fmt == "fake@1" or getattr(self.formats[fmt], "durable_starts", False) is True
            else "legacy"
        )
        await asyncio.to_thread(self.decisions.bind, run.run_id, path)
        self.spawn(run.run_id, fmt, driver, max_parallel=config.max_parallel)
        return await self.store.get(run.run_id)


async def prepare_workflow_run(
    run_store: RunStore,
    driver_factories: Mapping[str, RunDriverFactory],
    freeze_fn: Callable[[str, Path], Path],
    config: RunConfig,
    program_path: Path | str,
) -> tuple[RunRecord, str, RunDriver]:
    """启动 workflow run 的记录段：查工厂 → mint(pending) → 冻结程序 → 建驱动 → running。

    mint 后任一步失败立即 finish(failed)，不留 pending 残行。
    """
    fmt = config.format or ""
    factory = driver_factories.get(fmt)
    if factory is None:
        registered = ", ".join(sorted(driver_factories)) or "无"
        raise ValueError(
            f"格式 {fmt} 没有驱动工厂（已登记：{registered}）——"
            "工厂由插件经 get_run_driver_factories 登记"
        )
    program = Path(program_path)
    params = dict(config.params)
    run = await run_store.reserve_workflow(
        uuid.uuid4().hex[:12],
        config.program_ref,
        fmt,
        labels=dict(config.labels),
        params=params,
        work_dir=config.work_dir,
        max_parallel=config.max_parallel,
    )
    try:
        frozen = freeze_fn(run.run_id, program)
        driver = factory.create(run, frozen, dict(config.params))
        await run_store.update_status(run.run_id, RunStatus.RUNNING)
    except RunOccupiedError as e:
        # 占用拒绝不是启动崩溃：显式落占用原因，不贴 crash_during_start
        await run_store.finish(run.run_id, RunStatus.FAILED, error=str(e))
        raise
    except Exception as e:
        await run_store.finish(run.run_id, RunStatus.FAILED, error=f"crash_during_start: {e}")
        raise
    return run, fmt, driver
