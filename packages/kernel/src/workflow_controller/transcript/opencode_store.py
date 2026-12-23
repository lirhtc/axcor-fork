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

"""opencode.db 只读访问原语：路径解析、只读连接、行查询与 part 解码。

驱动流式读取与检查点重放共用的单一定义处；只依赖标准库。
"""

from __future__ import annotations

import json
import os
import sqlite3
from itertools import chain
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator

# 只读连接等待写入锁释放的时长（毫秒）；opencode 的写入是亚毫秒级，
# 超时只在罕见争用时触发，由调用方按 best-effort 回退
BUSY_TIMEOUT_MS = 5000


def opencode_db_path(env: dict[str, str] | None = None) -> Path:
    """解析 opencode 会话库路径：XDG_DATA_HOME 优先，回落 HOME/.local/share。"""
    e = env or os.environ
    xdg = e.get("XDG_DATA_HOME") or str(Path(e.get("HOME") or Path.home()) / ".local" / "share")
    return Path(xdg) / "opencode" / "opencode.db"


def connect_readonly(path: Path) -> sqlite3.Connection:
    """保留 SQLite 的打开错误，转义路径中的 # 和 ?，连接由调用方关闭。"""
    return sqlite3.connect(
        f"{path.absolute().as_uri()}?mode=ro", uri=True, timeout=BUSY_TIMEOUT_MS / 1000
    )


def open_ro_db(path: Path) -> sqlite3.Connection | None:
    """实时进度和回放在库暂不可用时沿用空结果。"""
    try:
        return connect_readonly(path)
    except sqlite3.Error:
        return None


def tables(db: sqlite3.Connection) -> set[str]:
    """兼容单版本、双写和没有 event 表的旧库。"""
    return {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def session_row(db: sqlite3.Connection, sid: str) -> tuple[bool, sqlite3.Row] | None:
    """按原生 ID 选择会话表，v2 未命中才查 v1。"""
    available = tables(db)
    for table in ("session_v2", "session"):
        if table in available:
            row = db.execute(f"SELECT * FROM {table} WHERE id=?", (sid,)).fetchone()
            if row is not None:
                return table == "session_v2", row
    return None


def v1_messages(
    db: sqlite3.Connection, sid: str
) -> Iterator[tuple[sqlite3.Row, list[sqlite3.Row]]]:
    """同库按原生消息分组，空会话不查 part，旧表可没有 part.session_id。"""
    messages = db.execute(
        "SELECT id, time_created, data FROM message WHERE session_id = ? ORDER BY time_created, id",
        (sid,),
    )
    columns = {row[1] for row in db.execute("PRAGMA table_info(part)")}
    if not {"message_id", "time_created", "id", "data"} <= columns:
        raise ValueError("Invalid OpenCode part table")
    first = messages.fetchone()
    if first is None:
        return
    scoped = "session_id" in columns
    parts: dict[str, list[sqlite3.Row]] = {}
    for part in db.execute(
        """
        SELECT * FROM part WHERE message_id IN (SELECT id FROM message WHERE session_id=?)
        ORDER BY time_created, CASE WHEN id NOT GLOB '*[^0-9]*' THEN CAST(id AS INTEGER) END, id
    """,
        (sid,),
    ):
        if scoped and part["session_id"] != sid:
            raise ValueError("OpenCode part session mismatch")
        parts.setdefault(part["message_id"], []).append(part)
    for message in chain((first,), messages):
        yield message, parts.pop(message["id"], [])


def v2_messages(db: sqlite3.Connection, sid: str) -> sqlite3.Cursor:
    """正文和旧导出均按 v2 数值序读取内嵌消息。"""
    return db.execute(
        "SELECT id, type, seq, time_created, data FROM session_message "
        "WHERE session_id = ? ORDER BY CAST(seq AS INTEGER), time_created",
        (sid,),
    )


def fetch_rows(
    sql: str,
    params: tuple[Any, ...] = (),
    env: dict[str, str] | None = None,
) -> list[tuple[Any, ...]]:
    """按 env 定位 opencode.db 执行只读查询；库缺失/锁/漂移均返回空列表。"""
    path = opencode_db_path(env)
    if not path.is_file():
        return []
    con = open_ro_db(path)
    if con is None:
        return []
    try:
        return con.execute(sql, params).fetchall()
    except sqlite3.Error:
        return []
    finally:
        con.close()


def parse_part(raw: str | None) -> dict[str, Any] | None:
    """解码 part 的 data JSON 串；空值或解码失败返回 None。"""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return None


def normalize_part(part: dict[str, Any]) -> list[dict[str, Any]]:
    """单个 part 归一为 0..N 条统一消息（tool part 拆 tool_use + tool_result）。"""
    ptype = part.get("type", "")
    if ptype == "text":
        text = str(part.get("text", "")).strip()
        if text:
            return [{"type": "text", "text": text}]
    elif ptype == "reasoning":
        text = str(part.get("text", "")).strip()
        if text:
            return [{"type": "thinking", "text": text}]
    elif ptype == "tool":
        state = part.get("state", {})
        if isinstance(state, dict):
            return [
                {
                    "type": "tool_use",
                    "name": str(part.get("tool", "")),
                    "id": str(part.get("callID", "")),
                    "input": state.get("input", {}),
                },
                {
                    "type": "tool_result",
                    "tool_use_id": str(part.get("callID", "")),
                    "content": str(state.get("output", "") or ""),
                    "is_error": state.get("status") == "error",
                },
            ]
    elif ptype == "step-start":
        return [{"type": "step_start"}]
    return []
