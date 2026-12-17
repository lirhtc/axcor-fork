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

"""按 Run 隔离的一次性计时器。"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable


class RunTimers:
    """管理同键重置、取消与到期回调。"""

    def __init__(self, notify: Callable[[str, str], None]) -> None:
        self._notify = notify
        self._pending: dict[str, dict[str, asyncio.TimerHandle]] = {}

    def arm_timer(self, run_id: str, timer_id: str, delay_s: float) -> None:
        """挂一次性定时器（runtime-only 不持久；同 id 重挂覆盖旧句柄）。"""
        self.cancel_timer(run_id, timer_id)
        loop = asyncio.get_running_loop()
        self._pending.setdefault(run_id, {})[timer_id] = loop.call_later(
            max(0.0, delay_s),
            self._fire,
            run_id,
            timer_id,
        )

    def cancel_timer(self, run_id: str, timer_id: str) -> None:
        """取消定时器（不存在或已触发 = 幂等 no-op）。"""
        handle = self._pending.get(run_id, {}).pop(timer_id, None)
        if handle is not None:
            handle.cancel()

    def cancel_run_timers(self, run_id: str) -> None:
        """取消该 Run 所有未触发的定时器（终态收尾用）。"""
        for handle in self._pending.pop(run_id, {}).values():
            handle.cancel()

    def _fire(self, run_id: str, timer_id: str) -> None:
        """先出表再通知，允许回调重设同键计时器。"""
        self._pending.get(run_id, {}).pop(timer_id, None)
        self._notify(run_id, timer_id)
