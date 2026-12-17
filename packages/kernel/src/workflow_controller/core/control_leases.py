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

"""Trusted, opt-in ownership of resource groups in a single kernel."""

from __future__ import annotations

import hashlib
import hmac
import math
import secrets
import sqlite3
import time
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from pathlib import Path


@dataclass(frozen=True)
class Lease:
    """Internal proof held by one controller. Never include credentials in diagnostics."""

    run_id: str
    controller: str
    epoch: int
    token: str = field(repr=False)


@dataclass(frozen=True)
class Recoverable:
    """A lost owner, reported without any capability to act on its behalf."""

    run_id: str
    epoch: int
    reason: str


class ControlLeases:
    """Authorize controller identities supplied by the host, independent of UI sessions."""

    def __init__(
        self,
        db_path: Path,
        authorize: Callable[[str, str], bool],
        *,
        ttl: float = 30.0,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Persist generation numbers across kernel restarts and feature toggles."""
        if not math.isfinite(ttl) or ttl <= 0:
            raise ValueError("invalid lease duration")
        self.db_path = db_path
        self._authorize = authorize
        self._clock = clock
        self._ttl = ttl
        self._current: ContextVar[Lease | None] = ContextVar("resource_authority", default=None)
        with self.transaction() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS kernel_leases (
                    run_id TEXT PRIMARY KEY REFERENCES resource_groups(run_id) ON DELETE CASCADE,
                    controller TEXT NOT NULL, epoch INTEGER NOT NULL, digest TEXT NOT NULL,
                    deadline REAL NOT NULL, ready INTEGER NOT NULL
                )
            """)

            conn.execute("""
                CREATE TABLE IF NOT EXISTS kernel_effects (
                    effect_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL REFERENCES kernel_leases(run_id) ON DELETE CASCADE,
                    epoch INTEGER NOT NULL, kind TEXT NOT NULL
                )
            """)

    @contextmanager
    def transaction(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        """Serialize ownership changes with conditional resource operations."""
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield conn
        finally:
            conn.close()

    def claim(self, run_id: str, actor: str, *, initial_ready: bool = False) -> Lease:
        """Give a lost group to one trusted controller, keeping replacement admission shut."""
        if not actor or not self._authorize(actor, run_id):
            raise PermissionError("controller not authorized")
        with self.transaction() as conn:
            if not conn.execute(
                "SELECT 1 FROM resource_groups WHERE run_id=?", (run_id,)
            ).fetchone():
                raise LookupError("unknown resource group")
            row = self._read(conn, run_id)
            now = self._clock()
            if row and row["digest"] and now < row["deadline"]:
                raise PermissionError("group already claimed")
            epoch = row["epoch"] + 1 if row else 1
            token = secrets.token_urlsafe(32)
            digest = hashlib.sha256(token.encode()).hexdigest()
            conn.execute(
                """INSERT INTO kernel_leases VALUES(?,?,?,?,?,?)
                   ON CONFLICT(run_id) DO UPDATE SET
                   controller=excluded.controller,epoch=excluded.epoch,digest=excluded.digest,
                   deadline=excluded.deadline,ready=excluded.ready""",
                (run_id, actor, epoch, digest, now + self._ttl, int(not row and initial_ready)),
            )
            return Lease(run_id, actor, epoch, token)

    def renew(self, lease: Lease) -> None:
        """A late heartbeat cannot revive an expired generation."""
        with self.transaction() as conn:
            self.require(conn, lease)
            conn.execute(
                "UPDATE kernel_leases SET deadline=? WHERE run_id=?",
                (self._clock() + self._ttl, lease.run_id),
            )

    def release(self, lease: Lease) -> None:
        """Invalidate the credential while preserving the monotonic generation."""
        with self.transaction() as conn:
            self.require(conn, lease)
            conn.execute(
                "UPDATE kernel_leases SET digest='',ready=0 WHERE run_id=?", (lease.run_id,)
            )

    def list_recoverable(self, actor: str) -> list[Recoverable]:
        """Report expiry or voluntary release only for groups the actor may control."""
        with self.transaction(write=False) as conn:
            return [
                Recoverable(row["run_id"], row["epoch"], "expired" if row["digest"] else "released")
                for row in conn.execute(
                    "SELECT * FROM kernel_leases WHERE deadline<=? OR digest='' ORDER BY run_id",
                    (self._clock(),),
                )
                if actor and self._authorize(actor, row["run_id"])
            ]

    @contextmanager
    def using(self, lease: Lease) -> Iterator[None]:
        """Bind the proof to this controller task and tasks spawned by it."""
        with self.transaction(write=False) as conn:
            self.require(conn, lease)
        token = self._current.set(lease)
        try:
            yield
        finally:
            self._current.reset(token)

    def admission_open(self, run_id: str) -> bool:
        """Legacy runs retain their previous admission until explicitly enrolled."""
        try:
            with self.transaction(write=False) as conn:
                if self._read(conn, run_id) is None:
                    return self._legacy_group_exists(conn, run_id)
                lease = self._current.get()
                if lease is None or lease.run_id != run_id:
                    return False
                self.require(conn, lease, ready=True)
                return True
        except PermissionError:
            return False

    def require(self, conn: sqlite3.Connection, lease: Lease, *, ready: bool = False) -> None:
        """Check proof and deadline in the same transaction as its protected write."""
        row = self._read(conn, lease.run_id)
        if (
            row is None
            or not self._authorize(lease.controller, lease.run_id)
            or row["controller"] != lease.controller
            or row["epoch"] != lease.epoch
            or row["deadline"] <= self._clock()
            or (ready and not row["ready"])
            or not hmac.compare_digest(
                row["digest"], hashlib.sha256(lease.token.encode()).hexdigest()
            )
        ):
            raise PermissionError("controller lease unavailable")

    @staticmethod
    def _read(conn: sqlite3.Connection, run_id: str) -> sqlite3.Row | None:
        """Read only the host-owned lease table."""
        cursor = conn.cursor()
        cursor.row_factory = sqlite3.Row
        return cursor.execute("SELECT * FROM kernel_leases WHERE run_id=?", (run_id,)).fetchone()

    def _legacy_group_exists(self, conn: sqlite3.Connection, run_id: str) -> bool:
        """A deleted lease must never cause a stale task to regain legacy privileges."""
        if self._current.get() is not None:
            return False
        return bool(
            conn.execute("SELECT 1 FROM resource_groups WHERE run_id=?", (run_id,)).fetchone()
        )

    def begin_effect(self, run_id: str, kind: str) -> Callable[[], None]:
        """Reserve an external call in the same write order as a competing claim."""
        with self.transaction() as conn:
            if self._read(conn, run_id) is None:
                if not self._legacy_group_exists(conn, run_id):
                    raise PermissionError("group unavailable")
                return _noop
            lease = self._current.get()
            if lease is None or lease.run_id != run_id:
                raise PermissionError("controller lease unavailable")
            self.require(conn, lease, ready=True)
            if conn.execute(
                "SELECT 1 FROM resource_group_control "
                "WHERE run_id=? AND (stop_requested OR closed)",
                (run_id,),
            ).fetchone():
                raise PermissionError("group unavailable")
            key = secrets.token_hex(16)
            conn.execute(
                "INSERT INTO kernel_effects VALUES(?,?,?,?)", (key, run_id, lease.epoch, kind)
            )

        def complete() -> None:
            """A late receipt may resolve only the operation issued by its original epoch."""
            with self.transaction() as conn:
                conn.execute(
                    "DELETE FROM kernel_effects WHERE effect_id=? AND run_id=? AND epoch=?",
                    (key, run_id, lease.epoch),
                )

        return complete

    def unresolved(self, lease: Lease) -> tuple[str, ...]:
        """A replacement must wait for outstanding work, even if its issuer has expired."""
        with self.transaction(write=False) as conn:
            self.require(conn, lease)
            return tuple(
                row["kind"]
                for row in conn.execute(
                    "SELECT kind FROM kernel_effects WHERE run_id=? ORDER BY rowid", (lease.run_id,)
                )
            )


def _noop() -> None:
    """Unmanaged calls have no durable reservation to release."""


@contextmanager
def guarded_effect(control: ControlLeases | None, run_id: str | None, kind: str) -> Iterator[None]:
    """Keep a reservation on exceptional exit until the outcome can be reconciled."""
    complete = control.begin_effect(run_id, kind) if control and run_id else _noop
    yield
    complete()
