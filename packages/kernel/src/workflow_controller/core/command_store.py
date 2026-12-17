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

"""内核命令的受理、执行许可和结果查询。"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


@dataclass(frozen=True)
class Command:
    """仅供已授权的同组调用者读取。"""

    owner: str
    key: str
    resource: str
    state: str
    result: dict[str, Any] | None


class CommandStore:
    """每个命令只可领取一次，调用线程负责避免阻塞事件循环。"""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        """每次操作在独立事务中完成，包含所有权检查。"""
        conn = sqlite3.connect(self.db_path)
        try:
            with conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS kernel_commands ("
                    "key TEXT PRIMARY KEY,owner TEXT NOT NULL,digest TEXT NOT NULL,resource TEXT NOT NULL,"
                    "state TEXT NOT NULL,result TEXT)"
                )
                yield conn
        finally:
            conn.close()

    @staticmethod
    def _read(conn: sqlite3.Connection, owner: str, key: str) -> tuple[Command | None, str]:
        """读到其他组的键也不返回命令内容。"""
        row = conn.execute(
            "SELECT owner,digest,resource,state,result FROM kernel_commands WHERE key=?", (key,)
        ).fetchone()
        if row is None:
            return None, ""
        if row[0] != owner:
            raise PermissionError("command owner mismatch")
        return Command(owner, key, row[2], row[3], json.loads(row[4]) if row[4] else None), row[1]

    def get(self, owner: str, key: str) -> Command | None:
        """实际执行结果未确定时返回 unknown。"""
        with self.connection() as conn:
            return self._read(conn, owner, key)[0]

    def accept_once(
        self, owner: str, key: str, payload: dict, resource: str
    ) -> tuple[Command, bool]:
        """对相同键校验调用者和摘要，不保存提示词或环境变量。"""
        if not key or not owner:
            raise ValueError("empty owner or key")
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
        with self.connection() as conn:
            changed = conn.execute(
                "INSERT INTO kernel_commands VALUES(?,?,?,?,'accepted',NULL) ON CONFLICT(key) DO NOTHING",
                (key, owner, digest, resource),
            ).rowcount
            cmd, prev = self._read(conn, owner, key)
            if cmd is None or prev != digest or resource != cmd.resource:
                raise ValueError("command conflict")
            return cmd, bool(changed)

    def claim(self, owner: str, key: str) -> bool:
        """唯一一次从可执行转为结果未知。"""
        with self.connection() as conn:
            return bool(
                conn.execute(
                    "UPDATE kernel_commands SET state='unknown' WHERE owner=? AND key=? AND state='accepted'",
                    (owner, key),
                ).rowcount
            )

    def finish(self, owner: str, key: str, result: dict) -> None:
        """写实际结果后才允许重放应答。"""
        with self.connection() as conn:
            if not conn.execute(
                "UPDATE kernel_commands SET state='done',result=? WHERE owner=? AND key=? AND state='unknown'",
                (json.dumps(result), owner, key),
            ).rowcount:
                cmd, _ = self._read(conn, owner, key)
                if not cmd or cmd.state != "done" or cmd.result != result:
                    raise ValueError("command not claimed or conflicting result")
