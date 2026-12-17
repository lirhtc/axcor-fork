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

"""单次人工输入的非原子写入顺序。"""

from collections.abc import Awaitable, Callable

WriteStep = Callable[[str, str], Awaitable[None]]


class SessionManager:
    """按顺序调用既有入队与留痕操作。"""

    def __init__(self, enqueue: WriteStep, record: WriteStep) -> None:
        self._enqueue = enqueue
        self._record = record

    async def send(self, session_id: str, text: str) -> None:
        """入队返回后才尝试留痕，此时消息可能已被消费，失败不可重投。"""
        await self._enqueue(session_id, text)
        await self._record(session_id, text)
