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

"""Axcor ID 到原生会话的只读调用链。"""

import gzip
import json
import subprocess
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from workflow_controller.api.session_api import SessionAPI
from workflow_controller.config.settings import AppConfig, SessionConfig
from workflow_controller.driver._transcript_paths import iter_jsonl
from workflow_controller.driver.claude import jsonl
from workflow_controller.driver.factory import get_driver_class
from workflow_controller.driver.transcript_manager import TranscriptManager
from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext
from workflow_controller.plugin.context import PluginServices
from workflow_controller.plugin.registry import _session_lookup_factories
from workflow_controller.session.manager import SessionPool
from workflow_controller.store.event_router import EventStoreRouter


@pytest.fixture
def host(tmp_path):
    """用实际的会话池与持久记录装配 API 和插件端口。"""
    pool = SessionPool()
    router = EventStoreRouter(tmp_path)
    pool.set_event_router(router)
    return SimpleNamespace(pool=pool, event_router=router, config=AppConfig(runtime="opencode"))


async def test_bound_codex_session_is_read_without_activating_driver(host, tmp_path, monkeypatch):
    """池内、离池、插件三种入口都使用同一绑定，重置后不能再读取旧历史。"""
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "claude_sdk")
    session = await host.pool.create(
        SessionConfig(name="worker", cwd=str(tmp_path), runtime="claude_cli")
    )
    api = SessionAPI(host)
    services = PluginServices(**_session_lookup_factories(host))
    with pytest.raises(ValueError, match="Session not found"):
        api.read_transcript("absent")
    with pytest.raises(ValueError, match="native session ID"):
        api.read_transcript(session.id)
    await host.pool.save_binding(session, "codex_cli", "native")
    path = tmp_path / ".codex/sessions/rollout-native.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text(
        '{"type":"session_meta","payload":{"id":"native"}}\n'
        '{"type":"event_msg","payload":{"type":"user_message","message":"hello"}}\n',
        encoding="utf-8",
    )
    before = host.event_router.get_session_sync(session.id)
    rows = api.read_transcript(session.id)
    assert rows == [RawInteraction(role="user", content="hello")]
    assert session.driver is None
    assert services.read_transcript(session.id) == rows
    assert host.pool.discard(session.id)
    assert api.read_transcript(session.id) == services.read_transcript(session.id) == rows
    assert host.pool.get(session.id) is None
    assert host.event_router.get_session_sync(session.id) == before
    await host.pool.save_binding(session, "codex_cli", None, fresh=True)
    with pytest.raises(ValueError, match="native session ID"):
        services.read_transcript(session.id)


async def test_cpx_reads_capture_instead_of_codex_rollout(host, tmp_path):
    """cpx 捕获缺失必须失败，不能悄悄改读同 ID 的原生文件。"""
    session = await host.pool.create(
        SessionConfig(
            name="wrapped",
            cwd=str(tmp_path),
            runtime="codex_cli",
            cli_wrapper="cpx",
            env_overrides={"CANNBOT_PROXY_DIR": "captures"},
        )
    )
    await host.pool.save_binding(session, "codex_cli", "native")
    assert host.pool.discard(session.id)
    rollout = tmp_path / ".codex/sessions/rollout-native.jsonl"
    rollout.parent.mkdir(parents=True)
    rollout.write_text('{"type":"session_meta","payload":{"id":"native"}}\n', encoding="utf-8")
    api = SessionAPI(host)
    with pytest.raises(ValueError, match="cpx capture file not found"):
        api.read_transcript(session.id)
    path = tmp_path / "captures/cpx-native.jsonl.gz"
    path.parent.mkdir()
    with gzip.open(path, "wt", encoding="utf-8") as out:
        json.dump({"type": "user", "message": {"content": "from capture"}}, out)
    assert api.locate_transcript_source(session.id)["filePath"] == str(path)
    assert [row.content for row in api.read_transcript(session.id)] == ["from capture"]
    assert host.pool.get(session.id) is None


@pytest.mark.parametrize("driver_id", ["claude_cli", "claude_sdk", "claude_code"])
def test_claude_bindings_use_the_same_reader(driver_id, tmp_path):
    """CLI、SDK 和旧别名只做分发，消息合并和用量均沿用原生解析器。"""
    path = tmp_path / "session.jsonl"
    path.write_text(
        '{"type":"user","message":{"content":"hello"}}\n'
        '{"type":"assistant","message":{"id":"a","content":[{"type":"text","text":"one"}]}}\n'
        '{"type":"assistant","message":{"id":"b","content":[{"type":"text","text":"two"}],'
        '"usage":{"input_tokens":5,"output_tokens":3}}}\n',
        encoding="utf-8",
    )
    ctx = TranscriptContext(driver_id=driver_id, native_session_id="session", source_path=path)
    assert TranscriptManager.locate_source(ctx).path == path
    rows = TranscriptManager.read_session(ctx)
    assert rows and rows == jsonl.read_session(str(path), "session")


def test_claude_source_errors_are_explicit_only_on_new_entry(tmp_path):
    """统一入口区分空、缺失、损坏和追加中的文件，保留旧入口的容错行为。"""
    path = tmp_path / "session.jsonl"
    ctx = TranscriptContext(driver_id="claude_cli", native_session_id="session", source_path=path)
    with pytest.raises(FileNotFoundError):
        TranscriptManager.read_session(ctx)
    path.touch()
    assert TranscriptManager.read_session(ctx) == []
    path.write_text('{"type":"user","message":{"content":"ok"}}\n{"type":', encoding="utf-8")
    assert [r.content for r in TranscriptManager.read_session(ctx)] == ["ok"]
    path.write_text("{broken}", encoding="utf-8")
    with pytest.raises(ValueError, match="line 1"):
        TranscriptManager.read_session(ctx)
    assert jsonl.read_session(str(path), "session") == []


def test_jsonl_reader_resumes_at_every_partial_write(tmp_path):
    """一条记录在任意字节处断开都只返回前一条，写完后可正常读取。"""
    path = tmp_path / "session.jsonl"
    line = r'{"values": [-1.2e+3, 1E-2, true, false, null, "\u0041中文"]}'.encode()
    with path.open("wb") as stream:
        stream.write(b'{"ok":1}\n')
        for byte in line:
            stream.flush()
            assert list(iter_jsonl(path)) == [{"ok": 1}]
            stream.write(bytes([byte]))
    assert list(iter_jsonl(path)) == [{"ok": 1}, json.loads(line)]


@pytest.mark.parametrize("tail", ["1e2e", "1.0.", "true.", "1e ", "01.", r'"\u0g', "1e+\n"])
def test_jsonl_reader_rejects_invalid_tails(tmp_path, tail):
    """数字和转义的语法错误以及已换行的半条记录不能静默丢弃。"""
    path = tmp_path / "session.jsonl"
    path.write_text('{}\n{"v":' + tail, encoding="utf-8")
    with pytest.raises(ValueError, match="line 2"):
        list(iter_jsonl(path))


def test_7z_reader_distinguishes_missing_archive_and_empty_member(tmp_path):
    """没有归档时不依赖本机工具，7z 的空输出需要核实同名成员存在。"""
    path = tmp_path / "session.jsonl.7z"
    ctx = TranscriptContext(driver_id="claude_cli", native_session_id="session", source_path=path)
    with patch("shutil.which", return_value=None), pytest.raises(FileNotFoundError):
        TranscriptManager.read_session(ctx)
    path.touch()
    empty = subprocess.CompletedProcess([], 0, b"")
    member = subprocess.CompletedProcess([], 0, b"Path = session.jsonl\nSize = 0\n")
    with patch("shutil.which", return_value="7zz"), patch("subprocess.run") as run:
        run.side_effect = [empty, member]
        assert TranscriptManager.read_session(ctx) == []
        assert [call.args[0][1] for call in run.call_args_list] == ["x", "l"]
        run.side_effect = [empty, empty]
        with pytest.raises(ValueError, match="Cannot read JSONL"):
            TranscriptManager.read_session(ctx)


async def test_dsh_read_is_not_implemented(host):
    """无读取能力的驱动显式报错，不会依赖 DSH 运行时或返回空会话。"""
    ctx = TranscriptContext(driver_id="dsh", native_session_id="native")
    with pytest.raises(NotImplementedError, match="DshDriver"):
        get_driver_class("dsh").read_session(ctx)
    with pytest.raises(NotImplementedError, match="DshDriver"):
        TranscriptManager.read_session(ctx)
    session = await host.pool.create(SessionConfig(name="worker", runtime="dsh"))
    await host.pool.save_binding(session, "dsh", "native")
    with pytest.raises(NotImplementedError, match="DshDriver"):
        SessionAPI(host).read_transcript(session.id)


def test_legacy_lookup_and_read_use_same_runtime(host, tmp_path, monkeypatch):
    """旧会话未保存任何驱动线索时，与原有运行时查询共用默认规则。"""
    monkeypatch.setenv("WORKFLOW_CONTROLLER_DRIVER", "codex_cli")
    row = {"native_session_id": "old", "config_json": json.dumps({"cwd": str(tmp_path)})}
    monkeypatch.setattr(host.event_router, "get_session_sync", lambda sid: row)
    api = SessionAPI(host)
    path = tmp_path / ".codex/sessions/rollout-old.jsonl"
    path.parent.mkdir(parents=True)
    path.write_text('{"type":"session_meta","payload":{"id":"old"}}\n', encoding="utf-8")
    assert api.effective_runtime("legacy") == "codex_cli"
    assert api.locate_transcript_source("legacy")["filePath"] == str(path)
    assert api.read_transcript("legacy") == []
    row["config_json"] = json.dumps({"driver_id": "", "cwd": str(tmp_path)})
    with pytest.raises(ValueError, match="driver_id"):
        api.read_transcript("legacy")
