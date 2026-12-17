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

"""Shared write transaction for one event database."""

from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


class SQLiteWriteConnection:
    """Protect the lazily opened connection across worker threads."""

    def __init__(self, path: Path) -> None:
        """Keep initialization and read-only calls off the write connection."""
        self._path = path
        self._connection: sqlite3.Connection | None = None
        self.lock = threading.RLock()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Serialize writes, including commit or rollback, under the same lock."""
        with self.lock:
            if self._connection is None:
                conn = sqlite3.connect(str(self._path), check_same_thread=False)
                conn.execute("PRAGMA busy_timeout=5000")
                self._connection = conn
            with self._connection as conn:
                yield conn
