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

"""从真实会话表和脱敏原生记录验证历史读取与导入。"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.api.usage_api import UsageAPI
from workflow_controller.config.settings import AppConfig, SessionConfig
from workflow_controller.driver.factory import DRIVERS, DriverSpec, get_transcript_reader
from workflow_controller.driver.transcript import ImportData, Message, TranscriptReader
from workflow_controller.session.events import EventType
from workflow_controller.session.manager import SessionPool
from workflow_controller.session.session import Session
from workflow_controller.store.event_router import EventStoreRouter

from .test_session_units import (
    _create_v1_tables,
    _create_v2_tables,
    _synthetic_opencode_db,
    _synthetic_opencode_db_v2,
)


@pytest.fixture
def controller(tmp_path, monkeypatch):
    """只允许读取临时目录，执行环境故意与实际驱动相反。"""
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("CLAUDE_CONFIG_DIR", str(tmp_path))
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "unknown")
    monkeypatch.delenv("OPENCODE_DB_PATH", raising=False)
    monkeypatch.delenv("OPENCODE_DB", raising=False)
    router = EventStoreRouter(tmp_path)
    pool = SessionPool()
    pool.set_event_router(router)
    orch = MagicMock(pool=pool, event_router=router, config=AppConfig())
    orch.auth_rotator.get_default_provider_index.return_value = None
    return SessionAPI(orch), pool, router


def _write(path, *rows, ending="\n"):
    """写入原生 JSONL 合成记录。"""
    path.parent.mkdir(exist_ok=True, parents=True)
    path.write_text("\n".join(map(json.dumps, rows)) + ending)
    return path


def _session(key, sid="sid", **env):
    """用不带厂商前缀的 ID 和不同于绑定的请求值构造会话。"""
    session = Session(
        config=SessionConfig(name="test", runtime="dsh", cwd="/work", env_overrides=env)
    )
    session.driver_id = key
    session.native_session_id = sid
    return session


def _text(text):
    """原生文本块。"""
    return {"type": "text", "text": text}


def _claude_user(text, **fields):
    """同一记录可带有原生身份或混合内容块。"""
    return {"type": "user", "message": {"content": text}, **fields}


async def test_registered_reader_serves_application_without_executor(
    controller, tmp_path, monkeypatch
):
    """仅注册读取器即可列举、导入和补全关联名称，查询摘要时不加载正文或执行器。"""
    from workflow_controller.core._subagent import summarize_subagent_transcript

    api, pool, router = controller
    calls = []

    class ExtraReader(TranscriptReader):
        framework = "extra"

        def list_importable(self, directory="", *, scan_user_homes=False):
            return [{"id": "sid", "directory": directory}]

        def read_import(self, native_id, directory="", *, scan_user_homes=False):
            assert native_id == "sid" and not scan_user_homes
            return tmp_path.resolve(), ImportData(
                cwd=directory, records=[Message("user", [_text("hi")])]
            )

        def summary(self, session):
            calls.append("summary")
            return "native title", "native model"

        def summarize_subagent(self, path, *, session=None, scan_user_homes=False):
            return 7, path.name

        def _load(self, session, native_id, path, cwd):
            calls.append("load")
            assert path == tmp_path.resolve() and cwd == "/work"
            yield Message("user", [_text("hi")])

        def _persist(self, session, unit, path, cwd):
            (unit.root / unit.sid).write_text(self.framework)

    spec = DriverSpec(
        "extra", lambda: pytest.fail("executor loaded"), "Unused", lambda: ExtraReader
    )
    monkeypatch.setitem(DRIVERS, "extra", spec)
    assert api.list_importable_sessions("extra", "/work") == [{"id": "sid", "directory": "/work"}]
    sid = await api.import_session("extra", "sid", "/work")
    session = pool.get(sid)
    session.config.runtime = "opencode"
    (info,) = api.list_sessions()
    assert (info.name, info.model) == ("native title", "native model")
    successor = await pool.create(SessionConfig(name="fab-handoff-1", model="explicit"))
    await router.add_handoff_relation(sid, successor.id)
    assert api.get_session(successor.id).predecessor == {"id": sid, "name": "native title"}
    assert api.get_session(sid).model == "native model"
    session.name, session.config.model = "fab-continue-2", "explicit"
    assert api.get_session(sid).name == "fab-continue-2"
    assert calls == ["summary"] * 3
    assert summarize_subagent_transcript("child", driver_id="extra") == (7, "child")
    assert next(iter(api.read_transcript(sid))).framework == "extra"
    assert calls[-1] == "load"
    get_transcript_reader(session.bound_driver_id).persist(session, tmp_path)
    assert (tmp_path / "sid.native/sid").read_text() == "extra"


@pytest.mark.parametrize("driver_id", ["claude_cli", "codex_cli", "dsh"])
async def test_unsupported_import_creates_no_session(controller, driver_id):
    """支持历史读取不等于允许从未纳管的原生来源导入。"""
    api, pool, _ = controller
    assert api.list_importable_sessions(driver_id) == []
    with pytest.raises(ValueError, match="not supported"):
        await api.import_session(driver_id, "sid", "/work")
    assert not pool.list_sessions()


async def test_claude_mixed_user_and_final_usage(tmp_path, controller):
    """有序保留混合块，只有提示进入 LOG_MANUAL，尾条用量不要求正文。"""
    api, pool, router = controller
    use = {"type": "tool_use", "name": "read", "id": "a", "input": None}
    result = {"type": "tool_result", "tool_use_id": "a", "content": "x" * 900, "is_error": True}
    prompt = {"type": "text", "text": "继续"}
    _write(
        tmp_path / "projects/-work/original.jsonl",
        {
            "type": "assistant",
            "sessionId": "original",
            "cwd": "/work",
            "message": {
                "content": [{"type": "thinking", "thinking": "plan"}, use],
                "model": "opus",
                "usage": {"input_tokens": 1},
            },
        },
        _claude_user([result, prompt]),
        {
            "type": "assistant",
            "timestamp": "2026-01-01T01:02:03Z",
            "message": {"usage": {"input_tokens": 4}},
        },
    )
    assert api.list_claude_sessions("/work")[0]["title"] == "继续"
    sid = await api.import_claude_session("original", "/work")
    assert pool.get(sid).config.model == "opus"
    events = await router.get_events(sid)
    assert [event.event_type for event in events] == [
        EventType.LOG_AUTO,
        EventType.ASSISTANT_MESSAGE,
        EventType.TOOL_USE,
        EventType.TOOL_RESULT,
        EventType.LOG_MANUAL,
        EventType.STEP_FINISH,
    ]
    assert events[-2].data["prompt"] == "继续"
    assert events[-3].data["is_error"] is True
    assert UsageAPI(router).snapshot().tokens_in == 4
    assert pool.discard(sid)
    before = router.get_session_sync(sid)
    first, mixed, empty = api.read_transcript(sid)
    assert first.role == "assistant" and first.content == [
        {"type": "thinking", "text": "plan"},
        use,
    ]
    assert first.model == "opus" and first.usage.input == 1
    assert mixed == Message(
        "user", [result, prompt], session_id="original", framework="claude-code"
    )
    assert empty.role == "assistant" and not empty.content and empty.usage.input == 4
    assert router.get_session_sync(sid) == before
    assert pool.get(sid) is None


def test_reader_reuse_alias_and_wrong_driver(tmp_path):
    """读取器实例可以交错读取，Claude 两种入口不能相互冒充。"""
    from workflow_controller.driver.claude.transcript import ClaudeReader

    reader = get_transcript_reader("claude_code")
    assert isinstance(reader, TranscriptReader)
    sessions = []
    for sid in ("one", "two"):
        # 无正文的元信息可跳过，Claude 接受没有 LF 的完整尾行。
        _write(
            tmp_path / f"projects/-work/{sid}.jsonl",
            {"type": "file-history-snapshot", "sessionId": None},
            {"type": "system", "subtype": "turn_duration", "content": None},
            _claude_user(sid),
            ending="",
        )
        sessions.append(_session("claude_sdk", sid, CLAUDE_CONFIG_DIR=str(tmp_path)))
    first, second = map(reader.load, sessions)
    assert list(second) == [
        Message("user", [_text("two")], session_id="two", framework="claude-code")
    ]
    assert list(first) == [
        Message("user", [_text("one")], session_id="one", framework="claude-code")
    ]
    with pytest.raises(ValueError, match="mismatch"):
        get_transcript_reader("claude_cli").load(sessions[0])
    with pytest.raises(ValueError, match="mismatch"):
        ClaudeReader("opencode").load(_session("opencode", CLAUDE_CONFIG_DIR=str(tmp_path)))
    with pytest.raises(ValueError, match="Unknown runtime"):
        get_transcript_reader("codex")
    sessions[0].config.cli_wrapper = "cpx"
    with pytest.raises(ValueError, match="wrapper"):
        reader.load(sessions[0])


async def test_only_persisted_binding_and_no_ambient_fallback(tmp_path, controller):
    """缺键的旧行可以读，坏键、未知键、丢失来源均不能按当前环境猜测。"""
    api, pool, router = controller
    with pytest.raises(ValueError, match="not found"):
        api.read_transcript("missing")
    assert not router.db_path.exists()
    _write(tmp_path / "projects/-work/s.jsonl", _claude_user("ok"))
    session = await pool.create(
        SessionConfig(
            name="test",
            cwd="/work",
            runtime="claude_cli",
            env_overrides={"CLAUDE_CONFIG_DIR": str(tmp_path)},
        )
    )
    session.driver_id = "opencode"
    session.native_session_id = "s"
    await pool.persist(session)
    config = session.config.model_dump()
    with closing(sqlite3.connect(router.db_path, isolation_level=None)) as db:
        db.execute("UPDATE sessions SET config_json=?", (json.dumps(config),))
        assert next(iter(api.read_transcript(session.id))).content[0]["text"] == "ok"
        for invalid in (
            *({**config, "driver_id": key} for key in (None, "", 42, "unknown", " ")),
            {**config, "runtime": None},
            {**config, "env_overrides": {}},
        ):
            db.execute("UPDATE sessions SET config_json=?", (json.dumps(invalid),))
            with pytest.raises(ValueError):
                list(api.read_transcript(session.id))


async def test_claude_rejects_foreign_and_escaped_file(tmp_path, controller):
    """拒绝其他项目、跨用户链接和串入另一个会话的记录。"""
    api, pool, _ = controller
    path = tmp_path / "projects/-work/s.jsonl"
    other = _write(tmp_path / "projects/-other/s.jsonl", _claude_user("private"))
    with pytest.raises(ValueError):
        await api.import_claude_session("s", "/work")
    path.parent.mkdir()
    path.symlink_to(other)
    with pytest.raises(ValueError):
        await api.import_claude_session("s", "/work")
    path.unlink()
    _write(path, _claude_user("private", sessionId="another"))
    with pytest.raises(ValueError, match="mismatch"):
        await api.import_claude_session("s", "/work")
    bad_tool = {"type": "tool_use", "id": "c"}
    _write(path, {"type": "assistant", "message": {"content": [bad_tool]}})
    with pytest.raises(ValueError, match="tool name"):
        list(
            get_transcript_reader("claude_cli").load(
                _session("claude_cli", "s", CLAUDE_CONFIG_DIR=str(tmp_path))
            )
        )
    assert not pool.list_sessions()


@pytest.mark.parametrize("make_db", [_synthetic_opencode_db, _synthetic_opencode_db_v2])
async def test_both_opencode_layouts_import_and_remain_bound(
    tmp_path, monkeypatch, controller, make_db
):
    """复用导出样本验证 v1/v2 导入、工具、模型和换库后的来源。"""
    api, pool, router = controller
    path = tmp_path / "history #1.db"
    make_db(path, "session")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(path))
    assert api.list_opencode_sessions()[0]["id"] == "session"
    sid = await api.import_opencode_session("session")
    assert pool.get(sid).config.model == "z/glm"
    assert pool.discard(sid)
    other = tmp_path / "other.db"
    make_db(other, "session")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(other))
    with closing(sqlite3.connect(other, isolation_level=None)) as db:
        db.execute(
            "DELETE FROM " + ("session" if make_db is _synthetic_opencode_db else "session_v2")
        )
    messages = list(api.read_transcript(sid))
    assert messages[0].role == "user" and messages[0].content[0]["text"] == "请构建"
    blocks = [b for msg in messages for b in msg.content]
    expected = {
        "type": "tool_use",
        "name": "bash",
        "id": "c1",
        "input": {"cmd": "ls"},
        "state": "completed",
        "started_at": "2025-07-28T10:00:02+00:00",
    }
    if make_db is _synthetic_opencode_db_v2:
        expected["exit_code"] = 0
    assert blocks[-2] == expected
    assert messages[1].id == "m2" and messages[1].usage.reasoning == 7
    assert messages[1].model == "glm" and messages[1].provider_id == "z"
    assert blocks[-1]["tool_use_id"] == "c1" and blocks[-1]["is_error"] is False
    assert "file-a" in str(blocks[-1]["content"])
    restored = pool.restore_from_store(sid)
    assert list(get_transcript_reader("opencode").load(restored)) == messages
    await pool.save_binding(restored, "opencode", None, fresh=True)
    assert "transcript_source" not in json.loads(router.get_session_sync(sid)["config_json"])
    with pytest.raises(ValueError):
        api.read_transcript(sid)


async def test_ordered_parts_and_consecutive_steps(tmp_path, monkeypatch, controller):
    """未完成任务不生成结果或子代理结束，步骤和最后更新各保存一次。"""
    api, _, router = controller
    path = tmp_path / "open.db"
    monkeypatch.setenv("OPENCODE_DB_PATH", str(path))
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.executescript("""
            CREATE TABLE session(id, title, directory, model);
            CREATE TABLE message(id,session_id,time_created,data);
            CREATE TABLE part(id,session_id,message_id,time_created,data);
            CREATE TABLE event(aggregate_id,type,seq,data);
            INSERT INTO session VALUES('s','demo','/work','glm');
            INSERT INTO message VALUES('m','s',0,'{"role":"assistant"}');
            INSERT INTO event VALUES('s','session.updated.1','9','{"info":{"tokens":{"input":20}}}');
            INSERT INTO event VALUES('s','session.updated.1','10','{"info":{"tokens":{"input":4}}}');
        """)
        parts = [
            {"type": "text", "text": "a"},
            {"type": "tool", "tool": "task", "state": {"status": "running", "output": "partial"}},
            {"type": "step-finish", "tokens": {"input": 1}},
            {"type": "step-finish", "reason": "error", "tokens": {"input": 2}},
            {"type": "text", "text": "b"},
        ]
        db.executemany(
            "INSERT INTO part VALUES(?,'s','m',?,?)",
            [(i, i * 1000, json.dumps(p)) for i, p in enumerate(parts, 1)],
        )
        sid = await api.import_opencode_session("s")
        events = await router.get_events(sid)
        assert [event.event_type for event in events] == [
            EventType.LOG_AUTO,
            EventType.ASSISTANT_MESSAGE,
            EventType.TOOL_USE,
            EventType.ITERATION_START,
            EventType.STEP_FINISH,
            EventType.STEP_FINISH,
            EventType.ASSISTANT_MESSAGE,
            EventType.STEP_FINISH,
        ]
        assert events[4].timestamp.timestamp() == 3
        assert events[5].timestamp.timestamp() == 4 and events[5].data["is_error"]
        assert UsageAPI(router).snapshot().tokens_in == 7
        (message,) = api.read_transcript(sid)
        assert message.id == "m" and message.usage.input == 3
        assert message.content[1]["state"] == "running"
        assert [b["type"] for b in message.content] == [
            "text",
            "tool_use",
            "text",
        ]
        db.execute("UPDATE part SET session_id='foreign'")
        with pytest.raises(ValueError, match="mismatch"):
            list(api.read_transcript(sid))


def _response(kind, **payload):
    """封装 Codex 的 response_item。"""
    return {"type": "response_item", "payload": {"type": kind, **payload}}


def test_codex_reads_only_matching_main_rollout(tmp_path, monkeypatch):
    """较新的子线程不能遮挡主线程，末条可无 LF，事件镜像不重复。"""
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "wrong"))
    session = _session("codex_cli")
    session.config.codex_subscription_home = str(tmp_path)
    reader = get_transcript_reader("codex_cli")
    root = tmp_path / "sessions"
    meta = {"type": "session_meta", "payload": {"id": "sid", "cwd": "/work"}}
    path = _write(
        root / "rollout-main-sid.jsonl",
        meta,
        {"type": "event_msg", "payload": {"type": "user_message", "message": "go"}},
        _response("message", role="user", content=[{"type": "input_text", "text": "go"}]),
        _response("function_call", name="bash", call_id="a", arguments='{"cmd":"ls"}'),
        _response("function_call_output", call_id="a", output="x" * 5100),
        _response("message", role="assistant", content="ok"),
        ending="",
    )
    os.utime(path, (1, 1))
    for i, field in enumerate(({"source": {"subagent": {}}}, {"parent_thread_id": "p"})):
        _write(
            root / f"rollout-{i}-sid.jsonl",
            {"type": "session_meta", "payload": {"id": "sid", **field}},
        )
    user, tool, result, last = reader.load(session)
    assert user == Message("user", [_text("go")], session_id="sid", framework="codex")
    assert tool.content[0]["input"] == {"cmd": "ls"}
    assert result.content == [{"type": "tool_result", "tool_use_id": "a", "content": "x" * 5100}]
    assert last == Message("assistant", [_text("ok")], session_id="sid", framework="codex")
    for change in ({"id": "other"}, {"thread_source": {"subagent": {}}}, {"cwd": "/else"}):
        _write(path, {"type": "session_meta", "payload": {**meta["payload"], **change}})
        with pytest.raises(ValueError):
            list(reader.load(session))
    for invalid in (
        _response("function_call", call_id="c"),
        _response("message", role="user", content=123),
    ):
        _write(path, meta, invalid)
        with pytest.raises(ValueError):
            list(reader.load(session))


_DSH_HEADER = {"type": "session", "version": 4, "id": "sid", "createdAt": 1, "cwd": "/work"}
_DSH_FILE = "sessions/--work--/sid/session.v4.jsonl"


def _event(seq, kind, **data):
    """DSH v4 每行都带序号和时间。"""
    return {"type": kind, "seq": seq, "time": 101 + seq, "data": data}


def _user(text):
    """构造明确来自用户的 DSH 消息。"""
    return _event(0, "user/message", source={"kind": "user"}, content=[_text(text)])


def test_dsh_v4_only(tmp_path):
    """按 UTF-16 码元定位工作区，仅支持来源确定、结构完整的主日志。"""
    session = _session("dsh", DSH_HOME=str(tmp_path))
    session.config.cwd = "/demo 🚀"
    path = tmp_path / "sessions/--demo~0020~D83D~DE80--/sid/session.v4.jsonl"
    reader = get_transcript_reader("dsh")
    header = {**_DSH_HEADER, "cwd": session.config.cwd}
    tool = {"type": "tool-call", "name": "check", "id": "c"}
    _write(
        path,
        header,
        _user("go"),
        _event(1, "assistant/message", message={"role": "assistant", "content": [tool]}),
        _event(2, "tool/result", message={"toolCallId": "c", "content": [_text("go")]}),
    )
    user, call, result = reader.load(session)
    assert user.content == [_text("go")] and call.content[0]["id"] == "c"
    assert result.content == [{"type": "tool_result", "tool_use_id": "c", "content": [_text("go")]}]
    for rows in (
        ({"type": "session", "sessionId": "sid"},),
        (header, {"type": "turn/error", "seq": 1}),
        (header, _event(1, "turn/error")),
        (header, _event(0, "user/message", source=None)),
        (header, _event(0, "tool/result")),
        (
            header,
            _event(
                0,
                "assistant/message",
                message={"role": "assistant", "content": [{"type": "tool-call"}]},
            ),
        ),
    ):
        _write(path, *rows)
        with pytest.raises(ValueError):
            list(reader.load(session))
    session.config.env_overrides.clear()
    with pytest.raises(ValueError):
        reader.load(session)


@pytest.mark.parametrize("ending", [b"", b"\r"])
def test_dsh_requires_lf_before_decoding_or_filtering(tmp_path, ending):
    """CRLF 有效，未提交的头、消息、过滤事件和损坏尾行都必须先报错。"""
    session = _session("dsh", DSH_HOME=str(tmp_path))
    reader = get_transcript_reader("dsh")
    path = tmp_path / _DSH_FILE
    path.parent.mkdir(parents=True)
    header = json.dumps(_DSH_HEADER).encode()
    path.write_bytes(header + ending)
    with pytest.raises(ValueError, match="Unterminated transcript line 1"):
        list(reader.load(session))
    first = _user("ok")
    committed = header + b"\r\n" + json.dumps(first).encode() + b"\r\n"
    for tail in (
        json.dumps({**first, "seq": 1}).encode(),
        json.dumps(_event(1, "turn/error")).encode(),
        b'{"seq":1',
        b'{"text":"\xe4\xb8',
    ):
        path.write_bytes(committed + tail + ending)
        messages = iter(reader.load(session))
        assert next(messages).content == [_text("ok")]
        with pytest.raises(ValueError, match="Unterminated transcript line 3"):
            next(messages)


@pytest.mark.parametrize("seq", [0, 2, True])
def test_dsh_sequence_includes_filtered_events(tmp_path, seq):
    """过滤事件也占用一个严格连续的整数序号。"""
    session = _session("dsh", DSH_HOME=str(tmp_path))
    _write(tmp_path / _DSH_FILE, _DSH_HEADER, _event(0, "turn/error"), _event(seq, "turn/error"))
    with pytest.raises(ValueError, match="event sequence"):
        list(get_transcript_reader("dsh").load(session))


async def test_claude_cross_user_permission_is_rechecked(controller, tmp_path, monkeypatch):
    """纳管时获准访问的其他用户目录，在撤回权限后不能继续读取。"""
    api, _, _ = controller
    users = tmp_path / "users"
    monkeypatch.setattr("workflow_controller.transcript.sources._USER_HOME_ROOTS", (users,))
    _write(
        users / "alice/.claude/projects/-work/other.jsonl",
        _claude_user("hello"),
    )
    monkeypatch.setattr(api, "claude_scan_user_homes", lambda: True)
    assert api.list_claude_sessions("/work")[0]["id"] == "other"
    sid = await api.import_claude_session("other", "/work")
    assert next(iter(api.read_transcript(sid))).role == "user"
    monkeypatch.setattr(api, "claude_scan_user_homes", lambda: False)
    assert not api.list_importable_sessions("claude_sdk", "/work")
    with pytest.raises(ValueError, match="authorized"):
        api.read_transcript(sid)


def _native_fixture(root, key, text):
    """用各自布局在不同根写入相同原生 ID。"""
    if key == "dsh":
        return _write(root / _DSH_FILE, _DSH_HEADER, _user(text))
    if key != "opencode":
        return _write(
            root / ".claude/projects/-work/sid.jsonl", _claude_user(text, sessionId="sid")
        )
    path = root / "opencode/opencode.db"
    path.parent.mkdir(parents=True)
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        _create_v2_tables(db)
        db.executescript("""
            ALTER TABLE session_v2 ADD COLUMN model;
            INSERT INTO session_v2 (id,title,directory,model)
            VALUES('sid','Native title','/work','{"providerID":"z","id":"glm"}');
        """)
        db.execute(
            "INSERT INTO session_message VALUES('m','sid','user','2',100,?)",
            (json.dumps({"text": text}),),
        )
    return path


@pytest.fixture
def v2_db(tmp_path, monkeypatch, controller):
    """给导入、双写及损坏用例提供同一份最小 v2 库。"""
    path = _native_fixture(tmp_path, "opencode", "go")
    monkeypatch.setenv("OPENCODE_DB_PATH", str(path))
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        yield db


def _add_assistant(db, content):
    """时间序与数字序一致，字符串序故意相反。"""
    db.execute(
        "INSERT INTO session_message VALUES('a','sid','assistant','10',105,?)",
        (json.dumps({"content": content}),),
    )


def test_opencode_v2_dual_write_and_no_ambient_db(tmp_path, v2_db):
    """双写选 v2 并按数值序读取，结果可以没有状态。"""
    _create_v1_tables(v2_db)
    v2_db.execute("INSERT INTO session(id,title) VALUES('sid','old')")
    tool = {"type": "tool", "name": "test", "state": {"content": ""}}
    _add_assistant(v2_db, [_text("a"), tool, _text("b")])
    reader = get_transcript_reader("opencode")
    with pytest.raises(ValueError):
        list(reader.load(_session("opencode")))
    user, assistant = reader.load(_session("opencode", XDG_DATA_HOME=str(tmp_path)))
    assert user.role == "user"
    assert assistant.content == [
        _text("a"),
        {"type": "tool_use", "name": "test", "state": "unknown"},
        {"type": "tool_result", "content": ""},
        _text("b"),
    ]


@pytest.mark.parametrize(
    ("key", "variable"),
    [
        ("claude_cli", None),
        ("claude_cli", "HOME"),
        ("claude_sdk", "HOME"),
        ("opencode", "XDG_DATA_HOME"),
        ("dsh", "DSH_HOME"),
    ],
)
async def test_execution_source_survives_restart(tmp_path, controller, monkeypatch, key, variable):
    """实际 query 启动后环境切换，登记和重启均不能把同名会话交给另一来源。"""
    from workflow_controller.session.events import Event

    api, pool, _ = controller
    original = tmp_path / "original"
    other = tmp_path / "other"
    monkeypatch.delenv("CLAUDE_CONFIG_DIR")
    monkeypatch.delenv("WORKFLOW_CONTROLLER_DRIVER")
    if variable is None:
        monkeypatch.delenv("HOME")
        monkeypatch.setattr(Path, "home", classmethod(lambda cls: original))
    else:
        monkeypatch.setenv(variable, str(original))
    path = _native_fixture(original, key, "first")
    foreign = _native_fixture(other, key, "second")
    session = await pool.create(SessionConfig(name="worker-1", cwd="/work", runtime=key))

    async def query(self, *args, **kwargs):
        """模拟驱动已拿到执行环境，返回原生 ID 前控制器的环境又发生变化。"""
        monkeypatch.setenv(variable or "HOME", str(other))
        yield Event.create(session.id, 1, EventType.ITERATION_START, {"session_id": "sid"})

    monkeypatch.setattr(DRIVERS[key].driver_class(), "query", query)
    async for event in session.query("start"):
        assert event.event_type == EventType.ITERATION_START, event.data
        await pool.register_native_id(session, event.data["session_id"], AsyncMock())
    assert session.config.env_overrides == {}
    if key == "opencode":
        from workflow_controller.driver.opencode import transcript

        with patch.object(transcript, "session_row", wraps=transcript.session_row) as lookup:
            info = api.get_session(session.id)
            assert info.model == "z/glm" and info.name == "Native title"
            lookup.assert_called_once()
    cold = EventStoreRouter(tmp_path)
    new_pool = SessionPool()
    new_pool.set_event_router(cold)
    restored = new_pool.restore_from_store(session.id)
    assert restored.config.env_overrides == {}
    assert next(iter(get_transcript_reader(key).load(restored))).content == [_text("first")]
    cold_api = SessionAPI(MagicMock(event_router=cold))
    assert next(iter(cold_api.read_transcript(session.id))).content == [_text("first")]
    before = restored.transcript_source
    await new_pool.register_native_id(restored, "sid", AsyncMock())
    assert restored.transcript_source == before
    for field in ("driver_id", "native_id", "cwd", "origin"):
        restored.transcript_source = {**before, field: "wrong"}
        with pytest.raises(ValueError):
            list(get_transcript_reader(key).load(restored))
    restored.transcript_source = before
    path.unlink()
    path.symlink_to(foreign)
    if key == "opencode":
        assert get_transcript_reader(key).summary(restored) == ("", "")
    with pytest.raises(ValueError):
        list(api.read_transcript(session.id))


async def test_claude_unreadable_sibling_does_not_block_import(controller, tmp_path, monkeypatch):
    """Python 3.12 的不可读同级主目录不能阻断已授权导入。"""
    api, _, _ = controller
    users = tmp_path / "users"
    monkeypatch.setattr("workflow_controller.transcript.sources._USER_HOME_ROOTS", (users,))
    monkeypatch.setattr(api, "claude_scan_user_homes", lambda: True)
    (users / "guest").mkdir(parents=True)
    _write(tmp_path / "projects/-work/s.jsonl", _claude_user("ok"))
    is_file = Path.is_file

    def guarded(path):
        """模拟 EACCES，避免测试依赖当前进程的文件权限。"""
        if "guest" in path.parts:
            raise PermissionError
        return is_file(path)

    monkeypatch.setattr(Path, "is_file", guarded)
    sid = await api.import_claude_session("s", "/work")
    assert next(iter(api.read_transcript(sid))).role == "user"


async def test_v2_task_and_missing_output(controller, v2_db):
    """从结构化结果提取子任务，空字段不能挡住有效 ID 和错误信息。"""
    api, _, router = controller
    envelope = '<task id="child"><task_result>answer</task_result></task>'
    parts = [
        {
            "type": "tool",
            "name": "task",
            "callID": None,
            "id": "call",
            "state": {"status": "completed", "content": [{"type": "text", "text": envelope}]},
        },
        {
            "type": "tool",
            "name": "test",
            "state": {"status": "error", "output": None, "error": "boom"},
        },
    ]
    _add_assistant(v2_db, parts)
    sid = await api.import_opencode_session("sid")
    events = await router.get_events(sid)
    use, start, stop, result, _, error = events[-6:]
    assert start.data["agent_id"] == stop.data["agent_id"] == "child"
    assert stop.data["content"] == "answer"
    assert use.data["id"] == result.data["tool_use_id"] == "call"
    assert result.data["content"] == envelope
    assert error.data == {"content": "boom", "is_error": True}
    assert list(api.read_transcript(sid))[-1].content[1]["content"] == parts[0]["state"]["content"]


@pytest.mark.parametrize("bad", ["missing_table", "null_info", "bad_tool", "bad_content"])
async def test_bad_opencode_import_creates_no_session(controller, v2_db, bad):
    """缺表、坏结构和缺少工具名都在创建本地会话之前拒绝。"""
    api, pool, router = controller
    if bad == "missing_table":
        v2_db.execute("DROP TABLE session_message")
    elif bad == "null_info":
        v2_db.executescript("""
            CREATE TABLE event(aggregate_id,type,seq,data);
            INSERT INTO event VALUES('sid','session.updated.1',1,'{"info":null}');
        """)
    else:
        _add_assistant(v2_db, [{"type": "tool"}] if bad == "bad_tool" else 123)
    with pytest.raises(ValueError):
        await api.import_opencode_session("sid")
    assert not pool.list_sessions() and not router.db_path.exists()


async def test_subagent_callback_respects_stored_binding(tmp_path, monkeypatch):
    """离池后复查身份和跨用户权限。无记录、读库失败或文件越界都不回退。"""
    from workflow_controller.core.orchestrator import Orchestrator

    orch = Orchestrator(AppConfig(claude_scan_user_homes=True), default_project_dir=tmp_path)
    users = tmp_path / "users"
    monkeypatch.setattr("workflow_controller.transcript.sources._USER_HOME_ROOTS", (users,))
    root = users / "alice/.claude"
    path = _write(root / "projects/-work/sid/subagents/agent-child.jsonl", _claude_user("fixture"))
    session = await orch.pool.create(
        SessionConfig(name="worker", cwd="/work", runtime="claude_sdk")
    )
    session.driver_id = "claude_sdk"
    session.bind_native_id("sid", imported_path=root.resolve())
    getattr(orch, "_cli_to_workflow_controller_session")["sid"] = session.id

    async def summary(file=path):
        data = {"agent_id": "child", "agent_transcript_path": str(file)}
        await getattr(orch, "_handle_subagent_stop_request")("sid", data)
        assert orch.pool.get(session.id) is None
        return data["content"]

    await orch.pool.persist(session)
    assert orch.pool.discard(session.id)
    assert await summary() == "fixture"
    assert await summary(_write(tmp_path / "agent-child.jsonl", _claude_user("wrong"))) == ""
    orch.config.claude_scan_user_homes = False
    assert await summary() == ""
    orch.config.claude_scan_user_homes = True
    with patch.object(orch.event_router, "read_session_binding", side_effect=sqlite3.Error):
        assert await summary() == ""
    with patch.object(orch.event_router, "read_session_binding", return_value=None):
        assert await summary() == ""
    session.transcript_source = None
    for key in ("claude_sdk", "opencode", "unknown", ""):
        session.driver_id = key
        await orch.pool.persist(session)
        assert await summary() == ""


def test_summary_usage_fallback(tmp_path):
    """优先顶层用量，非对象才回退到嵌套消息。"""
    from workflow_controller.core._subagent import summarize_subagent_transcript

    path = _write(
        tmp_path / "child.jsonl",
        {"usage": {"output_tokens": 50}, "message": None},
        {
            "usage": "bad",
            "message": {
                "usage": {"output_tokens": 30},
                "content": [{"type": "tool_use"}, _text("hello")],
            },
        },
        {"usage": {}, "message": {"usage": {"output_tokens": 70}}},
    )
    assert summarize_subagent_transcript(str(path)) == (80, "hello")
    for driver_id in (None, "", "unknown", "opencode"):
        assert summarize_subagent_transcript(str(path), driver_id=driver_id) == (0, "")


def test_closing_opencode_reader_releases_read_lock(tmp_path):
    """保留迭代器引用也可显式提前关闭，让另一连接立刻取得独占锁。"""
    path = _native_fixture(tmp_path, "opencode", "first")
    session = _session("opencode", OPENCODE_DB_PATH="", OPENCODE_DB=str(path))
    with closing(sqlite3.connect(path, timeout=0)) as writer:
        with closing(iter(get_transcript_reader("opencode").load(session))) as messages:
            assert next(messages).role == "user"
            with pytest.raises(sqlite3.OperationalError, match="locked"):
                writer.execute("BEGIN EXCLUSIVE")
        writer.execute("BEGIN EXCLUSIVE")


def test_claude_execution_and_sampling_resolve_config_at_call_time(tmp_path, monkeypatch):
    """带 ~、相对路径的实时采样使用与执行端一致的目录。"""
    from workflow_controller.core.context_reader import read_main_context, snapshot_main_source
    from workflow_controller.transcript.sources import claude_project_key

    monkeypatch.setenv("HOME", str(tmp_path))
    cwd = tmp_path / "project"
    cwd.mkdir()
    key = claude_project_key(str(cwd))
    for index, (setting, root) in enumerate(
        (("~/custom", tmp_path / "custom"), ("local", cwd / "local"))
    ):
        env = {"CLAUDE_CONFIG_DIR": setting}
        src = _write(
            root / f"projects/{key}/sid.jsonl",
            {"type": "assistant", "message": {"usage": {"input_tokens": index + 3}}},
        )
        assert read_main_context("claude_code", str(cwd), "sid", env) == index + 3
        target = tmp_path / f"copy-{index}"
        assert snapshot_main_source("claude_cli", str(cwd), "sid", target, env)
        assert target.read_bytes() == src.read_bytes()


def _rows(path):
    """读取刚导出的 JSONL。"""
    return [json.loads(line) for line in path.read_text().splitlines()]


def _metadata(path):
    """新旧入口读到相同的真实身份。"""
    meta = json.loads(path.with_suffix(".meta.json").read_text())
    assert meta["x_lake"] == meta["x_context_bay"]
    return meta["x_lake"]["data"]


@pytest.mark.parametrize("driver", ["claude_sdk", "claude_cli"])
def test_claude_agent_tree(tmp_path, driver):
    """Task/Agent 的工具 ID 和子代理 ID 不同，嵌套件平铺且不收独立成员。"""
    root = tmp_path / "projects/-work"

    def dispatch(sid, cid, child):
        """真实调用与回执共用同一个工具 ID。"""
        use = {"type": "tool_use", "id": cid, "name": "Agent", "input": {"subagent_type": "reader"}}
        result = {"type": "tool_result", "tool_use_id": cid, "content": "ok"}
        return (
            {
                "type": "assistant",
                "sessionId": "root",
                "agentId": sid,
                "message": {"content": [use]},
            },
            _claude_user([result], sessionId="root", agentId=sid, toolUseResult={"agentId": child}),
        )

    main = _write(
        root / "root.jsonl", *dispatch(None, "call-1", "one"), *dispatch(None, "resume", "one")
    )
    folder = root / "root/subagents"
    first = _write(folder / "agent-one.jsonl", *dispatch("one", "call-2", "two"))
    second = _write(
        folder
        / ("agent-two.jsonl" if driver == "claude_cli" else "agent-one/subagents/agent-two.jsonl"),
        _claude_user("child", agentId="two", parentAgentId="one", sessionId="root"),
    )
    _write(folder / "one.jsonl", _claude_user("unrelated"))
    _write(folder / "agent-worker.jsonl", _claude_user("other member"))
    _write(folder / "agent-foreign.jsonl", _claude_user("wrong parent", sessionId="other"))
    session = _session(driver, "root", CLAUDE_CONFIG_DIR=str(tmp_path))
    out = tmp_path / "units"
    assert get_transcript_reader(driver).persist(
        session, out, members=frozenset({"root", "worker"})
    ) == ["foreign"]
    unit = out / "root.native"
    assert (unit / "root.jsonl").read_bytes() == main.read_bytes()
    for file, sid, parent, call in (
        (first, "one", "root", "call-1"),
        (second, "two", "one", "call-2"),
    ):
        child = unit / "subagents" / f"{sid}.jsonl"
        assert child.read_bytes() == file.read_bytes()
        meta = _metadata(child)
        assert (meta["parentSessionId"], meta["subagentSessionId"], meta["toolUseId"]) == (
            parent,
            sid,
            call,
        )
    assert len(list((unit / "subagents").iterdir())) == 4


def test_codex_interleaved_terminals_and_usage(tmp_path):
    """两条交错命令的退出码和缓存桶不串线，孤立轮询仍保留。"""
    session = _session("codex_cli")
    session.config.codex_subscription_home = str(tmp_path)
    rows = [
        {"type": "session_meta", "payload": {"id": "sid", "model_provider": "provider"}},
        {"type": "turn_context", "payload": {"model": "m"}},
    ]

    def chunk(cid, terminal, status, text, incoming):
        """同一终端的第二次响应为纯轮询，用量按最后一次输入和累计输出合并。"""
        args = {"session_id": terminal, "chars": ""} if terminal else {"cmd": "run"}
        rows.extend(
            [
                _response(
                    "function_call",
                    name="write_stdin" if terminal else "exec_command",
                    arguments=json.dumps(args),
                    call_id=cid,
                ),
                _response(
                    "function_call_output",
                    call_id=cid,
                    output=f"Chunk ID: {cid}\nProcess {status}\nOutput:\n{text}",
                ),
                {
                    "type": "token_usage_record",
                    "payload": {
                        "usage": {
                            "input_tokens": incoming,
                            "cached_input_tokens": 10,
                            "output_tokens": 20,
                            "reasoning_output_tokens": 5,
                        }
                    },
                },
            ]
        )

    chunk("a", None, "running with session ID 1", "A", 20)
    chunk("b", None, "running with session ID 2", "B", 30)
    chunk("p2", 2, "exited with code 0", "2", 40)
    chunk("p1", "1", "exited with code 7", "1", 50)
    chunk("orphan", 42, "exited with code 0", "?", 60)
    _write(tmp_path / "sessions/rollout-main-sid.jsonl", *rows)
    a, ar, b, br, orphan, _ = get_transcript_reader("codex_cli").load(session)
    assert a.model == "m" and a.provider_id == "provider"
    assert (a.content[0]["exit_code"], b.content[0]["exit_code"]) == (7, 0)
    assert ar.content == [
        {"type": "tool_result", "tool_use_id": "a", "content": "A1", "is_error": True}
    ]
    assert br.content == [
        {"type": "tool_result", "tool_use_id": "b", "content": "B2", "is_error": False}
    ]
    assert (
        a.usage.input,
        a.usage.cache_read,
        a.usage.output,
        a.usage.reasoning,
        a.usage.total,
    ) == (40, 10, 30, 10, 90)
    assert b.usage.total == 80 and orphan.content[0]["name"] == "write_stdin"


def test_codex_child_generation_and_symlink(tmp_path):
    """同名多代、链接与非派发回执不能替换真实子件。"""
    session = _session("codex_cli")
    session.config.codex_subscription_home = str(tmp_path)
    root = tmp_path / "sessions"

    def spawn(sid, parent=None):
        """头指向真实父线程。"""
        return {"type": "session_meta", "payload": {"id": sid, "parent_thread_id": parent}}

    _write(
        root / "rollout-root-sid.jsonl",
        spawn("sid"),
        _response("function_call", name="spawn_agent", call_id="c", arguments="{}"),
        _response("function_call_output", call_id="nope", output={"agent_id": "other"}),
        _response("function_call_output", call_id="c", output={"agent_id": "child"}),
    )
    path = _write(root / "rollout-a-child.jsonl", spawn("child", "sid"))
    _write(root / "rollout-other.jsonl", spawn("other", "sid"))
    duplicate = _write(root / "rollout-b-child.jsonl", spawn("child", "sid"))
    reader = get_transcript_reader("codex_cli")
    for i in range(2):
        out = tmp_path / f"out{i}"
        assert reader.persist(session, out) == ["child"]
        assert not list((out / "sid.native/subagents").iterdir())
        if not i:
            duplicate.unlink()
            foreign = tmp_path / "elsewhere"
            path.rename(foreign)
            path.symlink_to(foreign)


@pytest.mark.parametrize("compressed", [True, False])
def test_dsh_tree_with_or_without_catalog(tmp_path, compressed):
    """同时验证真实回执、catalog 去重、多帧压缩、子头和未提交尾行。"""
    import sys

    if sys.version_info >= (3, 14):
        from compression import zstd
    else:
        from backports import zstd
    root = tmp_path / "sessions/--work--"
    session = _session("dsh", DSH_HOME=str(tmp_path))
    call = {"type": "tool-call", "id": "c", "name": "subagent", "arguments": '{"prompt":"run"}'}
    result = {"toolCallId": "c", "isError": False, "content": [_text("started subagent child")]}
    rows = [
        _DSH_HEADER,
        _event(
            0,
            "assistant/message",
            message={"role": "assistant", "content": [call]},
            usage={"inputTokens": 10, "outputTokens": 5},
        ),
        _event(1, "tool/result", message=result),
    ]
    if compressed:
        rows.extend(
            (
                _event(2, "subagent/catalog", childId="child"),
                _event(3, "subagent/catalog", childId="sid"),
            )
        )
    main = _write(tmp_path / _DSH_FILE, *rows)
    child = _write(
        root / "child/session.v4.jsonl",
        {**_DSH_HEADER, "id": "child", "origin": "subagent", "parentSession": "sid"},
        _user("go"),
    )
    raw = main.read_bytes()
    if compressed:
        # Insight 的多帧夹具还使用旧式字符串 source。
        rows.append(_event(4, "user/message", source="user", content=[_text("next")]))
        raw = _write(main, *rows).read_bytes()
        main.unlink()
        main = main.with_suffix(".jsonl.zstd")
        main.write_bytes(zstd.compress(raw[:52]) + zstd.compress(raw[52:]))
    reader = get_transcript_reader("dsh")
    a, b, *following = reader.load(session)
    assert [m.content for m in following] == ([[_text("next")]] if compressed else [])
    assert a.usage.total == 15 and a.content[0]["input"] == {"prompt": "run"}
    assert b.content[0]["is_error"] is False
    out = tmp_path / "units"
    assert reader.persist(session, out) == (["sid"] if compressed else [])
    body = out / "sid.native/subagents/child.jsonl"
    assert body.read_bytes() == child.read_bytes() and _metadata(body)["toolUseId"] == "c"
    assert (out / "sid.native/sid.jsonl").read_bytes() == raw
    child.write_text(
        child.read_text().replace('"parentSession": "sid"', '"parentSession": "other"')
    )
    assert "child" in reader.persist(session, tmp_path / "bad-child")
    assert not (tmp_path / "bad-child/sid.native/subagents/child.jsonl").exists()
    main.write_bytes(zstd.compress(raw[:-1]) if compressed else raw[:-1])
    with pytest.raises(ValueError, match="Unterminated"):
        reader.persist(session, tmp_path / "bad")
    assert not list((tmp_path / "bad").iterdir())


@pytest.mark.parametrize("v2", [False, True])
def test_opencode_unit_preserves_order_state_and_parent(tmp_path, v2):
    """按原始消息保存状态，无结果不能生成占位，父子同库同版本。"""
    path = tmp_path / "oc.db"

    def tool(cid, status, **state):
        """创建带显式状态的原生工具记录。"""
        return {"type": "tool", "tool": "task", "callID": cid, "state": {"status": status, **state}}

    parts = [
        _text("before"),
        tool("a", "error", error="failed"),
        {"type": "reasoning", "text": "plan"},
        tool("b", "running", output="partial"),
        tool("c", "pending"),
        tool("d", "completed"),
        tool("e", "completed", output="answer", metadata={"sessionId": "child", "exit": 2}),
    ]
    data = {
        "role": "assistant",
        "tokens": {"input": 10, "output": 5, "reasoning": 2, "cache": {"read": 4, "write": 1}},
    }
    table = "session_v2" if v2 else "session"
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        _create_v1_tables(db)
        _create_v2_tables(db)
        db.execute(
            f"INSERT INTO {table}(id,parent_id) VALUES('sid',NULL),('child','sid'),('leaf','child')"
        )
        other = "session" if v2 else "session_v2"
        db.execute(f"INSERT INTO {other}(id,parent_id) VALUES('child','foreign')")
        if v2:
            db.execute(
                "INSERT INTO session_message VALUES('m','sid','assistant','1',100,?)",
                (json.dumps({**data, "content": parts}),),
            )
        else:
            db.execute("INSERT INTO message VALUES('m','sid',100,?)", (json.dumps(data),))
            db.executemany(
                "INSERT INTO part VALUES(?,'m',?,?)",
                [(str(i), i, json.dumps(p)) for i, p in enumerate(parts)],
            )
        for sid in ("child", "leaf"):
            if v2:
                db.execute(
                    "INSERT INTO session_message VALUES(?,?,'user','1',200,?)",
                    (sid, sid, json.dumps({"text": sid})),
                )
            else:
                db.execute(
                    "INSERT INTO message VALUES(?,?,200,?)",
                    (sid, sid, json.dumps({"role": "user", "content": sid})),
                )
    session = _session("opencode", OPENCODE_DB_PATH=str(path))
    reader = get_transcript_reader("opencode")
    (message,) = reader.load(session)
    assert message.id == "m" and message.usage.total == 20 and message.usage.reasoning == 2
    assert reader.persist(session, tmp_path / "out") == []
    unit = tmp_path / "out/sid.native"
    a, b = _rows(unit / "sid.jsonl")
    assert [p["type"] for p in a["message"]["content"]] == [
        "text",
        "tool_use",
        "thinking",
        *["tool_use"] * 4,
    ]
    turn = a["x_lake"]["data"]
    assert turn["reasoningTokens"] == 2
    assert [c["state"] for c in turn["toolCalls"]] == [
        "error",
        "running",
        "pending",
        "completed",
        "error",
    ]
    assert b["message"]["content"] == [
        {"type": "tool_result", "tool_use_id": "e", "content": "answer", "is_error": True}
    ]
    assert _metadata(unit / "subagents/child.jsonl")["toolUseId"] == "e"
    assert _metadata(unit / "subagents/leaf.jsonl")["parentSessionId"] == "child"
    assert _rows(unit / "subagents/child.jsonl")[0]["message"]["content"] == "child"
    # 同一父会话再次派发，旧工具不被新 ID 覆盖，两次调用都指向同一子件。
    repeat = tool("resume", "completed", output="again", metadata={"sessionId": "child"})
    with closing(sqlite3.connect(path, isolation_level=None)) as db:
        db.execute(f"INSERT INTO {table}(id,parent_id) VALUES('../bad','sid')")
        if v2:
            db.execute(
                "INSERT INTO session_message VALUES('r','sid','assistant','2',300,?)",
                (json.dumps({"content": [repeat]}),),
            )
        else:
            db.execute(
                "INSERT INTO message VALUES('r','sid',300,?)", (json.dumps({"role": "assistant"}),)
            )
            db.execute("INSERT INTO part VALUES('r','r',301,?)", (json.dumps(repeat),))
    again = tmp_path / "again"
    assert reader.persist(session, again) == ["../bad"]
    unit = again / "sid.native"
    assert _metadata(unit / "subagents/child.jsonl")["toolUseId"] == "e"
    assert [
        b["id"]
        for line in _rows(unit / "sid.jsonl")
        if line["type"] == "assistant"
        for b in line["message"]["content"]
        if b.get("input", {}).get("subagent_session_id") == "child"
    ] == ["e", "resume"]
    assert not (unit / "bad.jsonl").exists()


@pytest.mark.skipif(os.name != "posix", reason="默认主目录的属主证据仅适用于 POSIX")
@pytest.mark.parametrize("key", ["claude_sdk", "claude_cli", "opencode"])
def test_legacy_export_requires_matching_account_project_and_session(tmp_path, monkeypatch, key):
    """旧导出须有稳定的本机账户、项目和原生身份证据，普通读不作回退。"""
    import pwd
    from types import SimpleNamespace

    from workflow_controller.transcript.sources import claude_project_key

    home = tmp_path / "owner"
    cwd = home / "project"
    cwd.mkdir(parents=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(home)))
    for name in ("CLAUDE_CONFIG_DIR", "OPENCODE_DB", "OPENCODE_DB_PATH", "XDG_DATA_HOME"):
        monkeypatch.delenv(name, raising=False)
    session = _session(key)
    session.config.cwd = str(cwd)
    reader = get_transcript_reader(key)

    def native(root, work):
        """另一 HOME 中也有相同原生 ID，禁止误读。"""
        if key == "opencode":
            dbpath = root / ".local/share/opencode/opencode.db"
            if not dbpath.exists():
                dbpath.parent.mkdir(parents=True)
                _synthetic_opencode_db(dbpath, "sid")
            with closing(sqlite3.connect(dbpath, isolation_level=None)) as db:
                db.execute("UPDATE session SET directory=?", (str(work),))
        else:
            _write(
                root / ".claude/projects" / claude_project_key(str(cwd)) / "sid.jsonl",
                _claude_user("ok", sessionId="sid", cwd=str(work)),
            )

    native(home, cwd)
    assert reader.persist(session, tmp_path / "out") == []
    assert (tmp_path / "out/sid.native/sid.jsonl").is_file()
    with pytest.raises(ValueError):
        list(reader.load(session))
    other = tmp_path / "other"
    native(other, cwd)
    monkeypatch.setenv("HOME", str(other))
    with pytest.raises(ValueError):
        reader.persist(session, tmp_path / "moved")
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(other)))
    with pytest.raises(ValueError):
        reader.persist(session, tmp_path / "foreign")
    monkeypatch.setattr(pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(home)))
    session.transcript_source = {}
    with pytest.raises(ValueError):
        reader.persist(session, tmp_path / "corrupt")
    session.transcript_source = None
    session.config.env_overrides = {
        "OPENCODE_DB_PATH" if key == "opencode" else "CLAUDE_CONFIG_DIR": ""
    }
    with pytest.raises(ValueError):
        reader.persist(session, tmp_path / "empty")
    session.config.env_overrides = {}
    native(home, "/wrong")
    with pytest.raises(ValueError):
        reader.persist(session, tmp_path / "wrong")
