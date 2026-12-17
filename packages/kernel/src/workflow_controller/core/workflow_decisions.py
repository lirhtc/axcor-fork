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

"""按运行串行提交启动动作、驱动状态和通知消费进度。"""

from __future__ import annotations

import json
import sqlite3
import uuid
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from workflow_controller.config.settings import LoopConfig
from workflow_controller.core.workflow_adoption import check_progress
from workflow_controller.plugin.run_driver import SessionSpec, StartProcess, StartSession

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from workflow_controller.plugin.run_driver import RunAction


def encode_start(action: RunAction) -> dict[str, Any]:
    """只序列化明确支持的命令，禁止可执行对象反序列化。"""
    if isinstance(action, StartProcess):
        return dict(kind="process", data=asdict(action))
    if not isinstance(action, StartSession):
        raise TypeError(type(action).__name__)
    data = asdict(action)
    if action.spec.loop is not None:
        data["spec"]["loop"] = action.spec.loop.model_dump(mode="json")
    return dict(kind="session", data=data)


def decode_start(doc: dict[str, Any]) -> RunAction:
    """还原旧插件动作，命令号由应用单独传递。"""
    if doc["kind"] == "process":
        return StartProcess(**doc["data"])
    if doc["kind"] != "session":
        raise ValueError("unsupported workflow command")
    data = dict(doc["data"])
    spec = dict(data.pop("spec"))
    if spec.get("loop") is not None:
        spec["loop"] = LoopConfig.model_validate(spec["loop"])
    if spec.get("allowed_tools") is not None:
        spec["allowed_tools"] = tuple(spec["allowed_tools"])
    return StartSession(spec=SessionSpec(**spec), **data)


class DecisionStore:
    """资源库和应用库共用 SQLite 文件，提交决定无需跨库事务。"""

    def __init__(self, path: Path) -> None:
        self.path = path

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """外键使被删除的 Run 不再接收决定。"""
        conn = sqlite3.connect(self.path)
        try:
            with conn:
                conn.execute("PRAGMA foreign_keys=ON")
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS workflow_decisions ("
                    "run_id TEXT PRIMARY KEY REFERENCES runs(run_id) ON DELETE CASCADE,"
                    "path TEXT NOT NULL, consumed INTEGER NOT NULL DEFAULT 0)"
                )
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS workflow_pending ("
                    "run_id TEXT REFERENCES workflow_decisions(run_id) ON DELETE CASCADE,"
                    "key TEXT PRIMARY KEY, payload TEXT NOT NULL)"
                )
                yield conn
        finally:
            conn.close()

    def bind(self, run_id: str, path: str) -> str:
        """单一持久路径，恢复不得覆盖已选路径。"""
        with self.transaction() as conn:
            conn.execute(
                "INSERT OR IGNORE INTO workflow_decisions(run_id,path) VALUES (?,?)", (run_id, path)
            )
            return conn.execute(
                "SELECT path FROM workflow_decisions WHERE run_id=?", (run_id,)
            ).fetchone()[0]

    def commit(
        self,
        run_id: str,
        blob: dict,
        consumed: int,
        starts: list[RunAction],
        completed: tuple[str, ...] = (),
    ) -> list[str]:
        """仅在三个写操作一起成功后才能向内核派发。"""
        keys = [uuid.uuid4().hex for _ in starts]
        with self.transaction() as conn:
            check_progress(conn, run_id)
            if not conn.execute(
                "UPDATE workflow_decisions SET consumed=consumed+? WHERE run_id=? AND path='application'",
                (consumed, run_id),
            ).rowcount:
                raise ValueError("unbound workflow")
            conn.execute(
                "INSERT OR REPLACE INTO run_driver_state(run_id,blob,updated_at) VALUES(?,?,?)",
                (run_id, json.dumps(blob, default=str), datetime.now(UTC).isoformat()),
            )
            for key in completed:
                conn.execute("DELETE FROM workflow_pending WHERE run_id=? AND key=?", (run_id, key))
            for key, action in zip(keys, starts, strict=True):
                conn.execute(
                    "INSERT INTO workflow_pending(run_id,key,payload) VALUES (?,?,?)",
                    (run_id, key, json.dumps(encode_start(action))),
                )
        return keys

    def pending(self, run_id: str) -> list[tuple[str, RunAction]]:
        """读取未确认命令，保持原始派发次序。"""
        with self.transaction() as conn:
            return [
                (key, decode_start(json.loads(data)))
                for key, data in conn.execute(
                    "SELECT key,payload FROM workflow_pending WHERE run_id=? ORDER BY rowid",
                    (run_id,),
                )
            ]

    def acknowledge(self, run_id: str, key: str) -> None:
        """只移除已持久化结果的本组命令。"""
        with self.transaction() as conn:
            check_progress(conn, run_id)
            conn.execute(
                "DELETE FROM workflow_pending WHERE run_id=? AND key=? AND EXISTS("
                "SELECT 1 FROM kernel_commands WHERE owner=? AND key=? AND state='done')",
                (run_id, key, run_id, key),
            )
