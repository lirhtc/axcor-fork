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

"""开放准入不能唤醒任何既有成员。"""

from pathlib import Path

from workflow_controller.api.run_api import RunAPI

from .test_group_control import FakeFactory, GroupHarness, OneShotDriver


async def test_opening_admission_does_not_resume_member(tmp_path: Path) -> None:
    driver = OneShotDriver()
    h = GroupHarness(tmp_path, FakeFactory("fake@1", driver))
    api = RunAPI(h.coord)
    rid = await h.start()
    try:
        await h.eventually(lambda: bool(driver.activated))
        sid = driver.activated[0].session_id
        await api.pause(rid)
        h.coord.groups.open_admission(rid)
        assert h.so.resumed == []
        assert (await h.store.get(rid)).status == "paused"
        payload = {"answer": "ok"}
        assert (await api.resume(rid, payload)).status == "running"
        assert h.so.resumed == [sid]
        await h.eventually(lambda: any(c.kind == "resumed" for c in driver.controls))
        assert driver.controls[-1].payload == payload
    finally:
        await h.coord.stop_run(rid)
