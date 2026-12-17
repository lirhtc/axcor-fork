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

"""旧库与可选应用表的资源组生命周期写入，调用方持有 SQLite 写事务。"""

from __future__ import annotations

import uuid
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import sqlite3


def ensure_run_history(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS resource_group_history (
            group_id TEXT PRIMARY KEY,
            run_id TEXT NOT NULL,
            status TEXT NOT NULL,
            archived_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    """)
    # 清理标记必须比 runs 行活得久，不能级联。
    conn.execute("CREATE TABLE IF NOT EXISTS pending_run_cleanup (run_id TEXT PRIMARY KEY)")
    # 其他宿主在执行受管命令前也会检查 stop_requested，不能只关闭本进程的准入。
    conn.execute("""
        CREATE TRIGGER IF NOT EXISTS stop_pending_deletion AFTER INSERT ON pending_run_cleanup
        BEGIN
            INSERT INTO resource_group_control(run_id,stop_requested,closed)
            VALUES(NEW.run_id,1,0)
            ON CONFLICT(run_id) DO UPDATE SET stop_requested=1;
        END
    """)


def _tables(conn: sqlite3.Connection) -> set[str]:
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def _retire_controller(conn: sqlite3.Connection, run_id: str, tables: set[str]) -> None:
    if (
        "kernel_effects" in tables
        and conn.execute(
            "SELECT 1 FROM kernel_effects WHERE run_id = ? LIMIT 1", (run_id,)
        ).fetchone()
    ):
        raise ValueError(f"run {run_id} 有尚未完成的操作，不能更换资源组")
    if (
        "kernel_commands" in tables
        and any(r[1] == "state" for r in conn.execute("PRAGMA table_info(kernel_commands)"))
        and conn.execute(
            "SELECT 1 FROM kernel_commands WHERE owner=? AND state='unknown' LIMIT 1",
            (run_id,),
        ).fetchone()
    ):
        raise ValueError(f"run {run_id} 有尚未确认的命令，不能更换资源组")
    if "kernel_leases" in tables:
        conn.execute(
            "UPDATE kernel_leases SET digest='', ready=0, deadline=0 WHERE run_id=?",
            (run_id,),
        )
    if "workflow_adoption" in tables:
        conn.execute("DELETE FROM workflow_adoption WHERE run_id=?", (run_id,))


def retire_group(conn: sqlite3.Connection, run_id: str, *, reopen: bool) -> None:
    """封存当前代，按业务 ID 清理其命令，保留其他组及已存的执行进度。"""
    if (
        reopen
        and conn.execute("SELECT 1 FROM pending_run_cleanup WHERE run_id=?", (run_id,)).fetchone()
    ):
        raise ValueError(f"run {run_id} 正在删除")
    tables = _tables(conn)
    _retire_controller(conn, run_id, tables)
    conn.execute(
        "INSERT INTO resource_group_history(group_id,run_id,status)"
        " SELECT g.group_id, g.run_id, r.status FROM resource_groups g"
        " JOIN runs r USING(run_id) WHERE r.run_id=?",
        (run_id,),
    )
    if "workflow_pending" in tables:
        conn.execute("DELETE FROM workflow_pending WHERE run_id=?", (run_id,))
    if "workflow_decisions" in tables:
        path = None
        if reopen and any(
            r[1] == "path" for r in conn.execute("PRAGMA table_info(workflow_decisions)")
        ):
            path = conn.execute(
                "SELECT path FROM workflow_decisions WHERE run_id=?", (run_id,)
            ).fetchone()
        conn.execute("DELETE FROM workflow_decisions WHERE run_id=?", (run_id,))
        if path:
            conn.execute(
                "INSERT INTO workflow_decisions(run_id,path) VALUES (?,?)", (run_id, path[0])
            )
    if "kernel_commands" in tables:
        conn.execute(
            "DELETE FROM kernel_commands WHERE owner=? OR owner IN"
            " (SELECT group_id FROM resource_groups WHERE run_id=?)",
            (run_id, run_id),
        )
    if reopen:
        conn.execute(
            "UPDATE resource_groups SET group_id=? WHERE run_id=?",
            (f"rg:{uuid.uuid4().hex}", run_id),
        )
    else:
        root = f"{run_id}-root"
        conn.execute(
            "DELETE FROM scope_checkpoints WHERE scope_id=? OR parent_scope_id=?",
            (root, root),
        )
        conn.execute("DELETE FROM scopes WHERE root_scope_id=?", (root,))
