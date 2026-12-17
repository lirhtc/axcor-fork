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

"""Versioned application attachment to a group in the same trusted kernel."""

from __future__ import annotations

import json
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import sqlite3
    from collections.abc import Iterator

    from workflow_controller.core.control_leases import ControlLeases, Lease

_writer: ContextVar[Adoption | None] = ContextVar("workflow_writer", default=None)


@dataclass
class Adoption:
    """A controller's private view of one workflow and the version it may advance."""

    service: ControlLeases
    lease: Lease
    revision: int
    snapshot: dict[str, Any] | None
    cursor: int
    pending: tuple[str, ...]
    blocked: str | None

    @contextmanager
    def using(self) -> Iterator[None]:
        """Pass both the resource credential and business version to spawned work."""
        with self.service.using(self.lease):
            token = _writer.set(self)
            try:
                yield
            finally:
                _writer.reset(token)

    def activate(self) -> bool:
        """Reconcile again after driver restore, then atomically permit dispatch."""
        if self.blocked:
            return False
        with self.service.transaction() as conn:
            self.service.require(conn, self.lease)
            self.blocked = _block_reason(conn, self.lease.run_id)
            if self.blocked:
                return False
            row = conn.execute(
                "SELECT epoch,revision FROM workflow_adoption WHERE run_id=?",
                (self.lease.run_id,),
            ).fetchone()
            if not row or tuple(row) != (self.lease.epoch, self.revision):
                raise PermissionError("workflow version changed")
            conn.execute("UPDATE kernel_leases SET ready=1 WHERE run_id=?", (self.lease.run_id,))
            return True


def _block_reason(conn: sqlite3.Connection, run_id: str) -> str | None:
    """Honor persistent user intent ahead of any attempt to resume."""
    from workflow_controller.core.kernel_recovery import inspect_resources

    row = conn.execute(
        "SELECT r.status,c.stop_requested,c.closed FROM runs r "
        "LEFT JOIN resource_group_control c ON r.run_id=c.run_id WHERE r.run_id=?",
        (run_id,),
    ).fetchone()
    if row is None or row["stop_requested"] or row["closed"]:
        return "stopped"
    if row["status"] != "running":
        return row["status"]
    return inspect_resources(conn, run_id).blocked


def adopt_workflow(service: ControlLeases, lease: Lease) -> Adoption:
    """Re-read the committed decision and bind one version to the current generation."""
    with service.transaction() as conn:
        service.require(conn, lease)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS workflow_adoption (
                run_id TEXT PRIMARY KEY REFERENCES kernel_leases(run_id) ON DELETE CASCADE,
                epoch INTEGER NOT NULL, revision INTEGER NOT NULL
            )
        """)
        run_id = lease.run_id
        conn.execute("UPDATE kernel_leases SET ready=0 WHERE run_id=?", (run_id,))
        conn.execute(
            "INSERT INTO workflow_adoption VALUES(?,?,0) ON CONFLICT(run_id) DO UPDATE "
            "SET epoch=excluded.epoch,revision=workflow_adoption.revision+1",
            (run_id, lease.epoch),
        )
        revision = conn.execute(
            "SELECT revision FROM workflow_adoption WHERE run_id=?", (run_id,)
        ).fetchone()[0]
        snapshot = conn.execute(
            "SELECT blob FROM run_driver_state WHERE run_id=?", (run_id,)
        ).fetchone()
        decision = None
        pending = ()
        tables = {
            row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        if {"workflow_decisions", "workflow_pending"} <= tables:
            decision = conn.execute(
                "SELECT consumed,path FROM workflow_decisions WHERE run_id=?", (run_id,)
            ).fetchone()
            pending = tuple(
                row[0]
                for row in conn.execute(
                    "SELECT key FROM workflow_pending WHERE run_id=? ORDER BY rowid", (run_id,)
                )
            )
        blocked = _block_reason(conn, run_id)
        if not decision or decision["path"] != "application":
            blocked = blocked or "missing durable application"
        if not snapshot:
            blocked = blocked or "missing snapshot"
        return Adoption(
            service,
            lease,
            revision,
            json.loads(snapshot[0]) if snapshot else None,
            decision["consumed"] if decision else 0,
            pending,
            blocked,
        )


def check_progress(conn: sqlite3.Connection, run_id: str) -> None:
    """Fence old application tasks and require a matching revision on every state write."""
    if not conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='kernel_leases'"
    ).fetchone():
        return
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")
    if not conn.execute("SELECT 1 FROM kernel_leases WHERE run_id=?", (run_id,)).fetchone():
        return
    writer = _writer.get()
    if writer is None or writer.lease.run_id != run_id:
        raise PermissionError("no active controller")
    writer.service.require(conn, writer.lease, ready=True)
    if not conn.execute(
        "UPDATE workflow_adoption SET revision=revision+1 WHERE run_id=? AND epoch=? AND revision=?",
        (run_id, writer.lease.epoch, writer.revision),
    ).rowcount:
        raise PermissionError("workflow version changed")
    writer.revision += 1
