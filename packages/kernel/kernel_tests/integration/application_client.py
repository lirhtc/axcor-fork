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

"""只需公开应用接口和一个已知会话 ID 的 Python 客户端。"""

from workflow_controller.api.core_api import CoreAPI
from workflow_controller.api.subscription import EventSubscription


async def python_client(api: CoreAPI, sid: str, text: str) -> list[str]:
    """读取目标、订阅、直写并读回留痕，只消费公开接口。"""
    if api.session.get_session(sid) is None:
        raise LookupError(sid)
    events = EventSubscription(api.event)
    async for _ in events.replay():
        pass
    await api.session.inject_prompt(sid, text)
    return [
        row["data"]["prompt"]
        async for row in events.poll()
        if row["event_type"] == "log_manual" and row["session_id"] == sid
    ]
