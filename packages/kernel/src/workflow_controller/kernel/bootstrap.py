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

"""按宿主实例装配会话写入。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.core.orchestrator_helpers import _build_manual_prompt_event
from workflow_controller.kernel.core.session.manager import SessionManager

if TYPE_CHECKING:
    from workflow_controller.event.event_bus import EventBus
    from workflow_controller.session.manager import SessionPool


def create_session_manager(pool: SessionPool, bus: EventBus) -> SessionManager:
    """复用当前宿主的会话池和总线。"""

    async def record(session_id: str, text: str) -> None:
        """等待原总线留痕，拦截结果不改变注入返回值。"""
        await bus.emit(_build_manual_prompt_event(session_id, text))

    return SessionManager(lambda sid, text: pool.inject_prompt(sid, text), record)
