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

"""Claude 会话本身的身份和累计用量。"""

import json

import pytest

from workflow_controller.driver.claude.transcript import load_transcript
from workflow_controller.transcript.claude_jsonl import read_session


def test_legacy_claude_file_reader_retains_empty_results_and_comments(tmp_path):
    """旧的容错读取返回空列表，统一入口不能把损坏记录交给导入流程。"""
    path = tmp_path / "sid.jsonl"
    row = json.dumps({"type": "user", "message": {"content": "hello"}})
    for content in (None, "", row + "\n{"):
        if content is not None:
            path.write_text(content)
        assert read_session(str(path), "sid") == []
        with pytest.raises(ValueError):
            load_transcript(path, "sid")
    path.write_text("  # archived session\n" + row)
    assert [msg.text() for msg in read_session(str(path), "sid")] == ["hello"]


def test_claude_result_counts_are_not_a_second_step(tmp_path):
    """显式零输入与未知用量分开，整场 result 只计入累计值。"""
    path = tmp_path / "session.jsonl"
    rows = [
        {
            "sessionId": "sid",
            "type": "assistant",
            "message": {"content": "ok", "usage": {"input_tokens": 0}},
        },
        {
            "sessionId": "sid",
            "type": "result",
            "total_cost_usd": 0.25,
            "usage": {"input_tokens": 20, "output_tokens": 5},
        },
    ]
    path.write_text("\n".join(map(json.dumps, rows)))
    transcript = load_transcript(path, "sid")
    (message,) = transcript.interactions
    assert message.usage.input == 0 and message.usage.output is None
    assert transcript.meta.cumulative_usage.total == 25
    assert transcript.meta.cumulative_usage.cost == 0.25
    assert transcript.meta.cumulative_usage.context_tokens is None
    with pytest.raises(ValueError, match="mismatch"):
        load_transcript(path, "other")
