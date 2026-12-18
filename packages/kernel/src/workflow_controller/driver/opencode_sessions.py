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

"""OpenCode 本地会话的只读查询与导入数据。"""

from __future__ import annotations

import json
import logging
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.opencode import _resolve_opencode_db_path

if TYPE_CHECKING:
    from pathlib import Path

logger = logging.getLogger(__name__)


def _parse_opencode_model(raw: str | None) -> str | None:
    """Parse opencode model field (JSON or plain string) to 'provider/model'."""
    if not raw:
        return None
    if raw.startswith("{"):
        try:
            m = json.loads(raw)
            pid = m.get("providerID", "")
            mid = m.get("id", "")
            if pid and mid:
                return f"{pid}/{mid}"
            return mid or None
        except (json.JSONDecodeError, TypeError):
            pass
    return raw


def get_opencode_session_model(native_session_id: str) -> str | None:
    """Get the model in 'provider/model' format from opencode DB."""
    db_path = _resolve_opencode_db_path()
    if not db_path or not db_path.exists():
        return None
    try:
        with closing(sqlite3.connect(str(db_path))) as conn:
            row = conn.execute(
                "SELECT model FROM session WHERE id=?", (native_session_id,)
            ).fetchone()
        if not row or not row[0]:
            return None
        return _parse_opencode_model(str(row[0]))
    except Exception:
        return None


def get_opencode_session_title(native_session_id: str | None) -> str | None:
    """忽略占位标题。"""
    if not native_session_id:
        return None
    db_path = _resolve_opencode_db_path()
    if not db_path:
        return None
    try:
        with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            cur = conn.execute("SELECT title FROM session WHERE id = ?", (native_session_id,))
            row = cur.fetchone()
        if row and row["title"] and not row["title"].startswith("New session"):
            return row["title"]
    except sqlite3.Error:
        pass
    return None


def list_opencode_sessions(directory: str = "") -> list[dict[str, Any]]:
    """List importable sessions from the opencode DB, filtered by directory."""
    db_path = _resolve_opencode_db_path()
    if not db_path or not db_path.exists():
        return []
    try:
        with closing(sqlite3.connect(str(db_path))) as conn:
            if directory:
                rows = conn.execute(
                    """
                    SELECT id, title, time_created, time_updated,
                           tokens_input, tokens_output, cost, agent, model, directory
                    FROM session
                    WHERE (parent_id IS NULL OR parent_id = '')
                      AND (directory = ? OR directory IS NULL OR directory = '')
                    ORDER BY time_updated DESC
                """,
                    (directory,),
                ).fetchall()
            else:
                rows = conn.execute(
                    """
                    SELECT id, title, time_created, time_updated,
                           tokens_input, tokens_output, cost, agent, model, directory
                    FROM session
                    WHERE parent_id IS NULL OR parent_id = ''
                    ORDER BY time_updated DESC
                """,
                    (),
                ).fetchall()
        return [
            {
                "id": r[0],
                "title": r[1] or "Untitled",
                "created": r[2],
                "updated": r[3],
                "tokens": {"input": r[4] or 0, "output": r[5] or 0},
                "cost": r[6] or 0.0,
                "agent": r[7] or "default",
                "model": r[8] or "unknown",
                "directory": r[9] or ".",
            }
            for r in rows
        ]
    except Exception as e:
        logger.exception("list_opencode_sessions failed: %s", e)
        return []


def read_opencode_import_rows(
    db_path: Path, opencode_session_id: str
) -> tuple[str, str, str, list[Any]]:
    """读 opencode DB 的 session 行与消息 parts（含角色）；session 不存在抛 ValueError。"""
    with closing(sqlite3.connect(str(db_path))) as conn:
        row = conn.execute(
            "SELECT id, title, time_created, time_updated, directory, model FROM session WHERE id=?",
            (opencode_session_id,),
        ).fetchone()
        if not row:
            raise ValueError(f"Session {opencode_session_id[:12]} not found")

        parts = conn.execute(
            """
            SELECT p.data, p.time_created, json_extract(m.data, '$.role') as msg_role
            FROM part p JOIN message m ON p.message_id = m.id
            WHERE p.session_id=? ORDER BY p.time_created ASC
        """,
            (opencode_session_id,),
        ).fetchall()

    title = row[1] or "Imported Session"
    directory = row[4] or "."
    model = _parse_opencode_model(row[5]) or ""
    return title, directory, model, parts


def latest_usage(db_path: Path, opencode_session_id: str) -> list[Any]:
    """读取最后一次用量更新，保持导入会话之后再读取的顺序。"""
    with closing(sqlite3.connect(str(db_path))) as conn2:
        update_rows = conn2.execute(
            "SELECT data FROM event WHERE aggregate_id=? AND type='session.updated.1' ORDER BY seq DESC LIMIT 1",
            (opencode_session_id,),
        ).fetchall()
    return update_rows


def database_path() -> Path | None:
    """解析当前 OpenCode 数据源。"""
    return _resolve_opencode_db_path()
