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

"""Codex 普通 fork 的复制历史和有界引用历史。"""

import json
import sys

import pytest

from workflow_controller.driver.codex import CodexCLIDriver
from workflow_controller.driver.transcript_types import TranscriptContext

PARENT = "00000000-0000-4000-8000-000000000001"
CHILD = "00000000-0000-4000-8000-000000000002"
BRANCH = "00000000-0000-4000-8000-000000000003"
ROLLOUT = "00000000-0000-4000-8000-000000000004"


def _line(ordinal, channel, **payload):
    """按实际 UTF-8 编码计算引用的字节边界。"""
    row = {"ordinal": ordinal, "type": channel, "payload": payload}
    return (json.dumps(row, ensure_ascii=False) + "\n").encode()


def _message(ordinal, thread, text):
    """显式标注所属线程，确保引用段按各自的 ID 过滤。"""
    item = {
        "type": "AgentMessage",
        "id": f"msg-{ordinal}",
        "content": [{"type": "Text", "text": text}],
    }
    return _line(ordinal, "event_msg", type="item_completed", thread_id=thread, item=item)


def _fork(ordinal, thread, parent, prefix, *, rollout=None, attached=False):
    """用本文件首行序号和父文件的字节位置记录同一个截断点。"""
    return _line(
        ordinal,
        "session_meta",
        id=thread,
        history_mode="paginated",
        forked_from_id=parent,
        forked_from_ordinal_exclusive=ordinal,
        attached_thread=attached,
        history_base={
            "thread_id": rollout or parent,
            "end_ordinal_exclusive": ordinal,
            "end_byte_offset": len(prefix),
        },
    )


def _path(home, day, thread):
    """不同日期的线程共享同一个 Codex home。"""
    folder = home / "sessions/2026/01" / day
    folder.mkdir(parents=True, exist_ok=True)
    return folder / f"rollout-2026-01-{day}T12-00-00-{thread}.jsonl"


def _read(home, thread, path=None):
    """覆盖原生目录定位和离线指定叶子文件两种入口。"""
    ctx = TranscriptContext(
        driver_id="codex_cli",
        native_session_id=thread,
        cwd=str(home),
        codex_subscription_home=str(home),
        source_path=path,
    )
    return [row.content for row in CodexCLIDriver.read_session(ctx)]


def test_copied_fork_keeps_parent_messages_without_opening_parent(tmp_path):
    """文件里已经有父历史时，父线程的原文件可以不存在。"""
    child = _path(tmp_path, "02", CHILD)
    child.write_bytes(
        _line(0, "session_meta", id=CHILD, forked_from_id=PARENT)
        + _line(1, "session_meta", id=PARENT)
        + _message(2, PARENT, "copied")
        + _message(3, CHILD, "local")
    )
    assert _read(tmp_path, CHILD, child) == ["copied", "local"]


def test_nested_fork_uses_frozen_physical_prefixes(tmp_path):
    """revert 前后的文件可以有相同线程 ID，继承范围按物理文件和创建时的位置确定。"""
    parent = _path(tmp_path, "01", f"{PARENT}_{ROLLOUT}")
    prefix = _line(0, "session_meta", id=PARENT, history_mode="paginated")
    prefix += _message(1, PARENT, "第一轮")
    parent.write_bytes(prefix + _message(2, PARENT, "later") + b"{invalid}\n")
    _path(tmp_path, "01", PARENT).write_bytes(
        _line(0, "session_meta", id=PARENT, history_mode="paginated") + _message(1, PARENT, "other")
    )
    middle = _path(tmp_path, "02", CHILD)
    prefix = _fork(2, CHILD, PARENT, prefix, rollout=ROLLOUT)
    prefix += _message(3, CHILD, "第二轮")
    middle.write_bytes(prefix + _message(4, CHILD, "later"))
    branch = _path(tmp_path, "03", BRANCH)
    branch.write_bytes(_fork(4, BRANCH, CHILD, prefix) + _message(5, BRANCH, "第三轮"))
    assert _read(tmp_path, BRANCH) == ["第一轮", "第二轮", "第三轮"]


def test_archived_parent_uses_uncompressed_byte_offsets(tmp_path):
    """归档压缩不能改变分支可见的字节范围。"""
    if sys.version_info >= (3, 14):
        from compression import zstd
    else:
        from backports import zstd

    archive = tmp_path / "archived_sessions"
    archive.mkdir()
    prefix = _line(0, "session_meta", id=PARENT, history_mode="paginated")
    prefix += _message(1, PARENT, "父会话" * 100)
    parent = archive / f"rollout-old-{PARENT}.jsonl.zst"
    parent.write_bytes(zstd.compress(prefix + _message(2, PARENT, "later")))
    child = _path(tmp_path, "02", CHILD)
    child.write_bytes(_fork(2, CHILD, PARENT, prefix) + _message(3, CHILD, "child"))
    assert _read(tmp_path, CHILD) == ["父会话" * 100, "child"]


def test_nested_copied_history_only_allows_declared_ancestors(tmp_path):
    """复制型 fork 可继续派生，未声明的会话头仍视为串会话。"""
    path = _path(tmp_path, "03", BRANCH)
    copied = (
        _line(0, "session_meta", id=BRANCH, forked_from_id=CHILD)
        + _line(1, "session_meta", id=CHILD, forked_from_id=PARENT)
        + _line(2, "session_meta", id=PARENT)
        + _message(3, PARENT, "parent")
        + _message(4, CHILD, "child")
        + _message(5, BRANCH, "branch")
    )
    path.write_bytes(copied)
    assert _read(tmp_path, BRANCH) == ["parent", "child", "branch"]
    path.write_bytes(copied + _line(6, "session_meta", id="other"))
    with pytest.raises(ValueError, match="session ID mismatch"):
        _read(tmp_path, BRANCH)


@pytest.mark.parametrize("case", ["attached", "missing", "cycle", "past_end"])
def test_fork_visibility_and_invalid_references(tmp_path, case):
    """附属会话隐藏父前缀，普通会话的无效引用不能静默丢失历史。"""
    parent = _path(tmp_path, "01", PARENT)
    prefix = _line(0, "session_meta", id=PARENT, history_mode="paginated")
    prefix += _message(1, PARENT, "parent")
    if case != "missing":
        parent.write_bytes(prefix[:-1] if case == "past_end" else prefix)
    source = CHILD if case == "cycle" else PARENT
    child = _path(tmp_path, "02", CHILD)
    child.write_bytes(
        _fork(2, CHILD, source, prefix, attached=case == "attached") + _message(3, CHILD, "child")
    )
    if case == "attached":
        assert _read(tmp_path, CHILD) == ["child"]
    else:
        with pytest.raises((ValueError, FileNotFoundError)):
            _read(tmp_path, CHILD)


@pytest.mark.parametrize("case", ["wrong_owner", "legacy", "outside_prefix"])
def test_reference_must_match_its_physical_source(tmp_path, case):
    """引用的文件名、线程归属和分页范围都必须一致。"""
    name = f"{BRANCH}_{PARENT}" if case == "wrong_owner" else PARENT
    mode = "legacy" if case == "legacy" else "paginated"
    meta = {"id": PARENT, "history_mode": mode}
    if case == "outside_prefix":
        meta["history_base"] = {
            "thread_id": BRANCH,
            "end_ordinal_exclusive": 2,
            "end_byte_offset": 1,
        }
    prefix = _line(0, "session_meta", **meta) + _message(1, PARENT, "foreign")
    _path(tmp_path, "01", name).write_bytes(prefix)
    _path(tmp_path, "02", CHILD).write_bytes(_fork(2, CHILD, PARENT, prefix))
    with pytest.raises(ValueError, match="history_base"):
        _read(tmp_path, CHILD)
