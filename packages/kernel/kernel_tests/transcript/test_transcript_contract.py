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

"""不同原生记录经公共入口输出同一套有序片段和 JSON 字段。"""

import json
import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from workflow_controller.driver.transcript import TranscriptReader

from tests.support import subprocess_python_paths


def _capture(driver_id, path):
    """同一段对话依次出现文字、调用、结果和后续文字。"""
    args = {"file": "notes"}
    if driver_id == "opencode":
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE session_v2(id, title, parent_id);
                CREATE TABLE session_message(id, session_id, type, seq, time_created, data);
                INSERT INTO session_v2 VALUES ('sid','history',NULL);
            """)
            content = [
                {"type": "text", "text": "before"},
                {
                    "type": "tool",
                    "id": "call",
                    "name": "read",
                    "state": {"status": "completed", "input": args, "output": "ok"},
                },
                {"type": "text", "text": "after"},
            ]
            db.execute(
                "INSERT INTO session_message VALUES ('a','sid','assistant',1,0,?)",
                (json.dumps({"content": content}),),
            )
            db.commit()
        return
    if driver_id == "codex_cli":
        rows = [{"type": "session_meta", "payload": {"id": "sid"}}]
        rows += [
            {"type": "response_item", "payload": item}
            for item in (
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "before"}],
                },
                {
                    "type": "function_call",
                    "name": "read",
                    "arguments": json.dumps(args),
                    "call_id": "call",
                },
                {
                    "type": "function_call_output",
                    "status": "completed",
                    "call_id": "call",
                    "output": "ok",
                },
                {
                    "type": "message",
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": "after"}],
                },
            )
        ]
    elif driver_id == "dsh":
        rows = [
            {"type": "session", "sessionId": "sid"},
            {"type": "text", "text": "before"},
            {"type": "tool_call", "tool": "read", "callId": "call", "input": args},
            {"type": "tool_result", "status": "completed", "callId": "call", "result": "ok"},
            {"type": "text", "text": "after"},
        ]
    else:
        rows = [
            {
                "type": "assistant",
                "message": {
                    "content": [
                        {"type": "text", "text": "before"},
                        {"type": "tool_use", "id": "call", "name": "read", "input": args},
                    ]
                },
            },
            {
                "type": "user",
                "message": {
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "call",
                            "content": "ok",
                            "is_error": False,
                        }
                    ]
                },
            },
            {"type": "assistant", "message": {"content": "after"}},
        ]
    path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")


@pytest.mark.parametrize(
    "driver_id", ["claude_code", "claude_cli", "claude_sdk", "codex_cli", "opencode", "dsh"]
)
def test_readers_share_one_public_shape(driver_id, tmp_path, monkeypatch):
    """消费者无需检查驱动类型，无需再解析工具参数。"""
    path = tmp_path / "history"
    _capture(driver_id, path)
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "unrelated")
    raw = path.read_bytes()
    history = TranscriptReader(driver_id).read_session("sid", path=path)
    assert path.read_bytes() == raw
    doc = json.loads(json.dumps(history.to_dict(), allow_nan=False))
    assert doc["meta"]["native_id"] == "sid"
    messages = doc["interactions"]
    assert all("tool_calls" not in msg and "content" not in msg for msg in messages)
    parts = [part for msg in messages for part in msg["parts"]]
    assert [part["kind"] for part in parts] == ["text", "tool_use", "tool_result", "text"]
    before, call, result, after = parts
    assert [before["value"], after["value"]] == ["before", "after"]
    assert call["name"] == "read" and call["arguments"] == {"file": "notes"}
    assert call["call_id"] == result["call_id"] == "call"
    assert (result["status"], result["output"]) == ("ok", "ok")


def test_dsh_requires_explicit_capture(tmp_path):
    """不给文件时不猜测 DSH 记录，也不支持列举。"""
    reader = TranscriptReader("dsh", cwd=str(tmp_path))
    with pytest.raises(ValueError, match="explicit"):
        reader.read_session("sid")
    with pytest.raises(NotImplementedError):
        reader.list_sessions()


def test_history_is_offline_in_a_clean_process(tmp_path):
    """实际读四种格式，禁止创建子进程、导入 CLI 或 SDK 实现。"""
    for driver_id in ("claude_sdk", "opencode", "codex_cli", "dsh"):
        _capture(driver_id, tmp_path / driver_id)
    probe = """
import sys
from pathlib import Path

def no_process(event, args):
    if event == "subprocess.Popen":
        raise AssertionError("offline history launched a process")

sys.addaudithook(no_process)
from workflow_controller.driver.transcript import TranscriptReader
for source in Path(sys.argv[1]).iterdir():
    history = TranscriptReader(source.name).read_session("sid", path=source)
    assert history.interactions
loaded = [name for name in sys.modules if name.startswith("workflow_controller.driver.")
          and name.endswith((".cli", ".sdk", ".cli_base"))]
assert not loaded, loaded
"""
    result = subprocess.run(
        [sys.executable, "-c", probe, str(tmp_path)],
        env={
            **os.environ,
            "PYTHONPATH": os.pathsep.join(subprocess_python_paths(Path(__file__).parent.resolve())),
        },
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_claude_missing_bound_home_does_not_scan_host(tmp_path, monkeypatch):
    """宿主目录中即使有同名会话，也不能替代明确指定的来源。"""
    host = tmp_path / "host"
    path = host / "projects" / "-demo" / "sid.jsonl"
    path.parent.mkdir(parents=True)
    _capture("claude_sdk", path)
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(host))
    reader = TranscriptReader("claude_sdk", cwd="/demo", env={"HOME": str(tmp_path / "other")})
    assert not reader.list_sessions("/demo")
    with pytest.raises(ValueError, match="not found"):
        reader.read_session("sid")
