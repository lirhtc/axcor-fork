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

"""交叉连接检查进度可见性和展示来源优先级。"""

from pathlib import Path
from unittest.mock import AsyncMock

from workflow_controller.core.runs import RunStore
from workflow_controller.core.workflow_store import SQLiteWorkflowStore, read_workflow_view


async def test_persisted_progress_and_live_view(tmp_path: Path) -> None:
    store = RunStore(tmp_path / "events.db")
    second = RunStore(store.db_path)
    try:
        run_id = (await store.create("P1", "test")).run_id
        read = SQLiteWorkflowStore(second)
        write = SQLiteWorkflowStore(store)
        busy = AsyncMock(side_effect=TimeoutError)
        assert await read_workflow_view(read, run_id, busy) is None
        await write.save(run_id, {"state": 1}, history=False)
        assert await read_workflow_view(read, run_id, busy) == {"state": 1}
        await write.save_projection(run_id, {"view": 2})
        active = AsyncMock(return_value={"view": 3})
        assert await read_workflow_view(read, run_id, active) == {"view": 3}
        assert await read_workflow_view(read, run_id, busy) == {"view": 2}
        assert await read.load(run_id) == {"state": 1}
        version = await write.checkpoint(run_id, {"state": 2})
        assert await write.checkpoint(run_id, {"state": 2}) == version
        assert version.startswith("driver-snapshot:")
        assert len(await second.list_driver_snapshots(run_id)) == 1
    finally:
        second.close()
        store.close()
