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

"""持久停止意图和资源关闭状态分开。"""

from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from workflow_controller.api.run_api import RunAPI
from workflow_controller.core.runs import RunStatus

from .test_group_control import FakeFactory, GroupHarness, OneShotDriver


async def test_accepted_stop_beats_late_finish(tmp_path: Path) -> None:
    h = GroupHarness(tmp_path, FakeFactory("fake@1", OneShotDriver()))
    run = await h.store.create("P", "fake@1")
    rid = run.run_id
    await h.coord.groups.request_stop(rid)
    with pytest.raises(ValueError, match="已受理停止"):
        await h.store.finish(rid, RunStatus.COMPLETED)
    with pytest.raises(RuntimeError, match="未确认退出"):
        await h.coord.groups.close(rid, AsyncMock(return_value=False))
    assert not (await h.coord.groups.for_run(rid)).closed
    assert (await h.store.get(rid)).finished_at is None
    await h.coord.recover_at_boot()
    for _ in range(2):
        assert (await RunAPI(h.coord).stop(rid)).status == RunStatus.STOPPED
    group = await h.coord.groups.for_run(rid)
    assert group.closed and group.stop_requested
    assert not h.so.started
    assert not h.coord.groups.admission_open(rid)
