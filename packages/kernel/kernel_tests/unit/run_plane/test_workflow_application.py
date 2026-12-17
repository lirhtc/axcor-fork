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

"""应用创建边界和重开绑定。"""

import sqlite3

import pytest

from workflow_controller.core.run_coordinator_helpers import RunConfig
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workflow_application import WorkflowController


async def test_creation_key_reopened(tmp_path):
    """主键已提交时，丢失应答不产生第二个组。"""
    path = tmp_path / "events.db"
    key = "0123abcdabcd"
    store = RunStore(path)
    params = dict(labels={}, params={}, work_dir=None, max_parallel=2)
    await store.reserve_workflow(key, "p", "fake", **params)
    store.close()
    store = RunStore(path)
    with pytest.raises(sqlite3.IntegrityError):
        await store.reserve_workflow(key, "p", "fake", **params)
    assert (await store.get(key)).status == "pending"
    store.close()


async def test_format_is_frozen(tmp_path):
    """后注册的格式对当前应用不可见。"""
    store = RunStore(tmp_path / "events.db")
    formats = {}
    app = WorkflowController(store, formats, lambda *args: None)
    formats["late"] = object()
    with pytest.raises(ValueError, match="late"):
        await app.start(RunConfig(format="late"), "ignored", lambda _, p: p)
    assert not app.formats
    store.close()
