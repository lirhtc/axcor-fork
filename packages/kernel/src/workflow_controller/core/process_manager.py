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

"""在事件循环内登记脚本启动和定时器代次。"""

from __future__ import annotations

import itertools
from dataclasses import dataclass


@dataclass
class SpawnIntent:
    run_id: str
    context: str | None
    stop_requested: bool = False


class ProcessManager:
    def __init__(self) -> None:
        self._pending: dict[str, SpawnIntent] = {}
        self._versions: dict[tuple[str, str], int] = {}
        self._generation = itertools.count(1)

    def register(self, run_id: str, proc_id: str, context: str | None) -> None:
        self._pending[proc_id] = SpawnIntent(run_id, context)

    def request_stop(self, run_id: str, context: str | None) -> None:
        for item in self._pending.values():
            if item.run_id == run_id and (context is None or context == item.context):
                item.stop_requested = True

    def settle(self, proc_id: str) -> bool:
        """后端返回，句柄接管占用。返回是否已收到停止请求。"""
        item = self._pending.pop(proc_id, None)
        return bool(item and item.stop_requested)

    def pending(self, run_id: str) -> bool:
        return any(item.run_id == run_id for item in self._pending.values())

    def arm(self, run_id: str, timer_id: str) -> int:
        version = next(self._generation)
        self._versions[run_id, timer_id] = version
        return version

    def cancel(self, run_id: str, timer_id: str) -> None:
        self._versions.pop((run_id, timer_id), None)

    def consume(self, run_id: str, timer_id: str, version: int) -> bool:
        if self._versions.get((run_id, timer_id)) != version:
            return False
        self.cancel(run_id, timer_id)
        return True
