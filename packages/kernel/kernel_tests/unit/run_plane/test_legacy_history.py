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

"""读取旧双游标的稳定顺序。"""

from workflow_controller.store.run_events_cursor import RunEventsCursor


class Sources:
    """只提供旧读取接口。"""

    def get_run_events_sync(self, run_id, since_id, limit):
        """时间倒序。"""
        return [dict(id=i, timestamp=4 - i) for i in [1, 2, 3] if i > since_id][:limit]

    def get_stamped_events_sync(self, run_id, since_id, limit):
        """时间戳相同。"""
        return [dict(id=i, timestamp=2, uuid=str(i)) for i in [1, 2, 4] if i > since_id][:limit]


def test_resume_legacy_cursor():
    """旧游标为 re=1、ev=0，断点恰好在相同 ID 中间。"""
    reader = RunEventsCursor(Sources())
    cursor = "eyJyZSI6IDEsICJldiI6IDB9"
    rows = []
    for _ in range(6):
        page, cursor, bound = reader.fetch("r", cursor, limit=1)
        assert bound == 1
        rows.extend(page)
    assert not page
    assert [(r["source"], r["id"]) for r in rows] == [
        ("events", 1),
        ("run_events", 2),
        ("events", 2),
        ("run_events", 3),
        ("events", 4),
    ]
    assert rows[-1]["uuid"] == "4"
