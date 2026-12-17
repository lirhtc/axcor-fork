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

"""退出事实与旧分页共用记录。"""

import asyncio
import sqlite3

import pytest

from workflow_controller.store.event_store import EventStore


async def test_process_exit_committed_before_notification(tmp_path):
    """两个写者并发收尾，恢复读取没有第二次投递。"""
    path = tmp_path / "events.db"
    first, other = EventStore(path), EventStore(path)
    data = {"proc_id": "p", "returncode": 0}
    await asyncio.gather(
        *(s.store_run_event("a", "process_exit", data, context="x") for s in (first, other))
    )
    reader = EventStore(path)
    assert reader.process_exit("b", "p") is None
    assert [reader.process_exit("a", "p")] == reader.get_run_events_sync("a")
    await reader.store_run_event("a", "process_exit", dict(data, returncode=1))
    assert reader.process_exit("a", "p")["data"] == data
    assert len(first.get_run_events_sync("a")) == 1
    await first.store_run_event("a", "process_exit", dict(data, proc_id="p41"))
    assert reader.last_process_number() == 41


async def test_exit_write_rejected(tmp_path):
    """失败的写入不能作为已完成结果使用。"""
    path = tmp_path / "events.db"
    store = EventStore(path)
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TRIGGER reject BEFORE INSERT ON run_events BEGIN SELECT RAISE(ABORT,'io'); END;"
        )
    with pytest.raises(sqlite3.IntegrityError):
        await store.store_run_event("r", "process_exit", {"proc_id": "p"})
    assert store.process_exit("r", "p") is None
