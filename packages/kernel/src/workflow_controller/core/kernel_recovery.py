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

"""Recover resource facts before handing any work to the application."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from typing import TYPE_CHECKING

from workflow_controller.core.runs import RunStatus

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

    from workflow_controller.core.runs import RunRecord, RunStore
    from workflow_controller.core.session_run_affiliation import SessionRunAffiliationService
    from workflow_controller.session.manager import SessionPool

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class ResourceFacts:
    """Internal recovery observations without a new public run status."""

    managed: bool = False
    commands: tuple[tuple[str, str], ...] = ()
    blocked: str | None = None


def inspect_resources(conn: sqlite3.Connection, run_id: str) -> ResourceFacts:
    """Check known side effects without replaying events or opening a model."""
    tables = {row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    managed = "kernel_leases" in tables and bool(
        conn.execute("SELECT 1 FROM kernel_leases WHERE run_id=?", (run_id,)).fetchone()
    )
    if (
        "pending_run_cleanup" in tables
        and conn.execute("SELECT 1 FROM pending_run_cleanup WHERE run_id=?", (run_id,)).fetchone()
    ):
        return ResourceFacts(managed=managed, blocked="pending deletion")
    pending = "kernel_effects" in tables and bool(
        conn.execute("SELECT 1 FROM kernel_effects WHERE run_id=?", (run_id,)).fetchone()
    )
    blocked = "external effect unconfirmed" if pending else None
    commands = []
    processes = set()
    if "kernel_commands" in tables:
        for key, state, resource, result in conn.execute(
            "SELECT key,state,resource,result FROM kernel_commands WHERE owner=? ORDER BY rowid",
            (run_id,),
        ):
            commands.append((key, state))
            if state == "unknown":
                blocked = "command outcome unconfirmed"
            if resource == "process" and state == "done":
                proc_id = json.loads(result or "{}").get("proc_id")
                if proc_id:
                    processes.add(proc_id)
                else:
                    blocked = "process identity unconfirmed"
    if "run_events" in tables:
        exits = set()
        for kind, proc_id in conn.execute(
            "SELECT DISTINCT event_type,json_extract(data,'$.proc_id') FROM run_events "
            "WHERE run_id=? AND event_type IN ('process_output','process_exit') "
            "AND json_valid(data)",
            (run_id,),
        ):
            if proc_id:
                (exits if kind == "process_exit" else processes).add(proc_id)
        processes.difference_update(exits)
    if processes:
        blocked = "process exit unconfirmed"
    return ResourceFacts(managed, tuple(commands), blocked)


class KernelRecovery:
    """Restore the resource layer with no application driver or graph dependency."""

    def __init__(self, store: RunStore) -> None:
        """Keep recovery observations separate from application state."""
        self.store = store
        self.observations: dict[str, ResourceFacts] = {}
        self.restoring = False

    @staticmethod
    async def restore_members(affiliation: SessionRunAffiliationService, pool: SessionPool) -> None:
        """Reuse the existing rules for implicit ownership and released sessions."""
        await affiliation.recover_at_boot(pool)

    async def restore(self, restore_files: Callable[[RunRecord], Awaitable[None]]) -> None:
        """Complete the resource scan before any application resumes."""
        if self.restoring:
            raise RuntimeError("resource recovery already running")
        self.restoring = True
        self.observations.clear()
        try:
            if not await self.store.has_runs_table():
                return
            runs = await self.store.list_runs(include_implicit=True)
            active = [run for run in runs if run.status in {RunStatus.RUNNING, RunStatus.PAUSED}]
            self.observations = await asyncio.to_thread(self._read, self.store.db_path, active)
            for run in active:
                facts = self.observations[run.run_id]
                if facts.blocked:
                    logger.warning("run %s recovery held: %s", run.run_id, facts.blocked)
                    continue
                if run.work_dir:
                    try:
                        await restore_files(run)
                    except Exception:
                        logger.exception("run %s workspace recovery held", run.run_id)
                        self.observations[run.run_id] = ResourceFacts(
                            facts.managed, facts.commands, "workspace recovery unconfirmed"
                        )
        finally:
            self.restoring = False

    @staticmethod
    def _read(db: Path, runs: list[RunRecord]) -> dict[str, ResourceFacts]:
        """Read one snapshot of the old database without creating missing tables."""
        with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
            conn.execute("BEGIN")
            return {run.run_id: inspect_resources(conn, run.run_id) for run in runs}
