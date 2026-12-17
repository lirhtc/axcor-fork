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

"""暂停响应前的成员可见性。"""

import asyncio
from pathlib import Path

from workflow_controller.api.run_api import RunAPI

from .test_group_control import FakeFactory, GroupHarness, OneShotDriver


async def test_pause_waits_for_registered_birth(tmp_path: Path) -> None:
    h = GroupHarness(tmp_path, FakeFactory("fake@1", OneShotDriver("late-slow")))
    gate = asyncio.Event()
    h.so.birth_gates["late-slow"] = gate
    rid = await h.start()
    try:
        await h.eventually(lambda: not h.coord.resources_quiet(rid))
        pause = asyncio.create_task(RunAPI(h.coord).pause(rid))
        await h.eventually(lambda: not h.coord.groups.admission_open(rid))
        assert not pause.done() and not h.coord.resources_quiet(rid)
        gate.set()
        assert (await pause).status == "paused"
        assert h.so.paused == [h.session_by_name("late-slow").id]
        assert h.coord.resources_quiet(rid)
    finally:
        gate.set()
        await h.coord.stop_run(rid)
