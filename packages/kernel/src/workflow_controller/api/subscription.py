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

"""每个订阅拥有独立的回放和增量游标。"""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

    from workflow_controller.api.event_api import EventAPI

log = logging.getLogger(__name__)


class EventSubscription:
    """按消费进度推进游标，无后台任务或共享监听器。"""

    def __init__(self, events: EventAPI) -> None:
        self._events = events
        self._cursor: str | None = None
        self._run_cursor: str | None = None
        self._run_snapshot_attempted = False

    async def _initialize(self) -> None:
        """在首条回放之前确定两段起点，空游标不得作为增量查询参数。"""
        if self._cursor is None:
            try:
                self._cursor = await asyncio.to_thread(self._events.snapshot_cursor) or None
            except Exception:
                log.exception("Session snapshot failed")
        if self._run_snapshot_attempted:
            return
        for attempt in range(2):
            try:
                self._run_cursor = (
                    await asyncio.to_thread(self._events.snapshot_run_event_cursor) or None
                )
                break
            except Exception:
                if attempt:
                    log.exception("Run snapshot failed")
        self._run_snapshot_attempted = True

    async def replay(self) -> AsyncIterator[dict[str, Any]]:
        """仅回放起点以内的会话事件，提前退出不影响增量游标。"""
        await self._initialize()
        if self._cursor is None:
            return
        try:
            recent = await asyncio.to_thread(self._events.get_recent_at_cursor, self._cursor, 50)
            for event in recent:
                yield vars(event).copy()
        except Exception:
            log.exception("Event replay failed")

    async def poll(self) -> AsyncIterator[dict[str, Any]]:
        """直接轮询以首次消费时为起点；先会话后 Run，两段独立容错。"""
        await self._initialize()
        if self._cursor is not None:
            try:
                self._cursor, events = await asyncio.to_thread(
                    self._events.get_since_cursor, self._cursor
                )
                for event in events:
                    yield vars(event).copy()
            except Exception as exc:
                log.debug("Event query failed: %s", exc)
        if self._run_cursor is None:
            return
        try:
            self._run_cursor, rows = await asyncio.to_thread(
                self._events.get_run_events_since_cursor, self._run_cursor
            )
            for row in rows:
                yield {
                    "rowid": row["id"],
                    "session_id": "",
                    "run_id": row["run_id"],
                    "context": row["context"],
                    "event_type": row["event_type"],
                    "iteration": 0,
                    "timestamp": row["timestamp"],
                    "data": row["data"],
                }
        except Exception as exc:
            log.debug("Run event query failed: %s", exc)
