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

"""将固定数据库和旧 HTTP 请求直接交给实际 ASGI 路由。"""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .test_run_api_contract import Harness

DATA = Path(__file__).parents[1] / "fixtures" / "compat"


async def test_frozen_resume_requests(tmp_path):
    """旧的非法请求不能修改状态，合法请求按原规则恢复。"""
    with closing(sqlite3.connect(tmp_path / "events.db")) as conn:
        conn.executescript((DATA / "b20aae0.sql").read_text())
    fixture = json.loads((DATA / "requests.json").read_text())
    harness = Harness(tmp_path)
    try:
        run_id = fixture["ids"]["paused"]
        assert (await harness.store.get(run_id)).status == "paused"
        for request in fixture["requests"]:
            reply = await harness.client.request(
                request["method"], request["path"], json=request["body"]
            )
            assert reply.status_code == request["status"]
            expected = "running" if request["status"] == 202 else "paused"
            assert (await harness.store.get(run_id)).status == expected
        for state in ("completed", "failed"):
            record = await harness.store.get(fixture["ids"][state])
            assert record.status == state
    finally:
        await harness.client.aclose()
        await harness.coord.shutdown()
        harness.store.close()
