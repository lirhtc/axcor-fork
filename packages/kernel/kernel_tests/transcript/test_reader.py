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

"""Replay local history without starting a model or reopening a live session."""

import json
import sqlite3
from pathlib import Path

import pytest

from workflow_controller.transcript.reader import TranscriptReader, UnsupportedTranscriptError
from workflow_controller.transcript.sources import TranscriptSource, claude_project_key


@pytest.mark.parametrize("runtime", ["claude_cli", "codex_cli", "opencode"])
def test_history_matches_export(runtime, tmp_path):
    """Persisted and live references locate the same three ordered records."""
    cwd = str(tmp_path)
    native = "offline-1"
    rows = [{"type": "session_meta", "payload": {"id": native}}, {"n": 1}, {"n": 2}]
    env = {"CLAUDE_CONFIG_DIR": cwd, "OPENCODE_DB_PATH": str(tmp_path / "opencode.db")}
    if runtime == "opencode":
        path = Path(env["OPENCODE_DB_PATH"])
        db = sqlite3.connect(path)
        db.executescript(
            """
            CREATE TABLE session(id TEXT PRIMARY KEY, parent_id TEXT, title TEXT);
            CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT, time_created INTEGER, data TEXT);
            CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT, time_created INTEGER, data TEXT);
            """
        )
        db.execute("INSERT INTO session (id) VALUES (?)", (native,))
        for n in range(3):
            data = json.dumps({"role": "user", "content": f"turn {n}"})
            db.execute("INSERT INTO message VALUES (?,?,?,?)", (str(n), native, n + 1, data))
        db.commit()
        db.close()
    else:
        if runtime == "codex_cli":
            path = tmp_path / ".codex" / "sessions" / f"rollout-{native}.jsonl"
        else:
            path = tmp_path / "projects" / claude_project_key(cwd) / f"{native}.jsonl"
        path.parent.mkdir(parents=True)
        path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    original = path.read_bytes()
    context = TranscriptReader.from_context(native, runtime=runtime, cwd=cwd, env=env)
    config = {"runtime": runtime, "cwd": cwd, "env_overrides": env}
    saved = TranscriptReader.from_roster(
        {"native_session_id": native, "config_json": json.dumps(config)}
    )
    assert saved == context
    out = tmp_path / "copy.jsonl"
    assert saved.export(out)
    records = context.records()
    assert records == [json.loads(line) for line in out.read_text().splitlines()]
    assert len(records) == 3
    if runtime == "opencode":
        assert [row["message"]["content"] for row in records] == ["turn 0", "turn 1", "turn 2"]
    else:
        assert records == rows
        assert out.read_bytes() == original
    assert path.read_bytes() == original


def test_unavailable_history_errors_are_distinct(tmp_path, monkeypatch):
    """Differentiate an unsupported runtime, an absent file and a denied read."""
    with pytest.raises(UnsupportedTranscriptError):
        TranscriptReader.from_context("native", runtime="unknown", cwd=str(tmp_path))
    source = TranscriptSource("claude-code", "claude-jsonl", tmp_path / "missing.jsonl")
    reader = TranscriptReader("native", source)
    with pytest.raises(FileNotFoundError):
        reader.records()
    source.path.touch()

    def denied(*args, **kwargs):
        """Simulate a denial independently of the test user's privileges."""
        raise PermissionError("access denied")

    monkeypatch.setattr("builtins.open", denied)
    with pytest.raises(PermissionError):
        reader.records()
