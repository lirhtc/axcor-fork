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

"""主动关闭准入、重启替换和取消结算。"""

import asyncio
from unittest.mock import MagicMock

from workflow_controller.core.resource_groups import ActivationReceipt, ResourceGroupManager
from workflow_controller.core.run_coordinator_helpers import RunRuntime, apply_session_activated
from workflow_controller.plugin.run_driver import SessionActivated


async def test_cancelled_receipt_cannot_release_next_slot() -> None:
    groups = ResourceGroupManager(MagicMock())
    rt = RunRuntime("r", "test", MagicMock(), max_parallel=1)
    other = RunRuntime("s", "test", MagicMock(), max_parallel=1)

    def live(sid: str) -> bool:
        return False

    groups.reserve(rt, replacing=None, context="a", queued=False)
    assert not groups.can_start(rt, live, None)
    assert groups.can_start(other, live, None)
    receipt = ActivationReceipt(lambda note: apply_session_activated(rt, note), "a", "a")
    task = asyncio.create_task(asyncio.sleep(1))
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    receipt.on_done(task)
    assert groups.can_start(rt, live, None)
    groups.reserve(rt, replacing=None, context="b", queued=False)
    receipt.settle(SessionActivated("a", "a"))
    assert rt.in_flight == 1 and not rt.session_ids
    apply_session_activated(rt, SessionActivated("b", "b"))
    assert not groups.can_start(rt, live, None)
    assert groups.can_start(rt, live, "b")
    groups.pause_admission("r")
    assert not groups.can_start(rt, live, "b")
    groups.open_admission("r")
    assert groups.can_start(rt, live, "b")
