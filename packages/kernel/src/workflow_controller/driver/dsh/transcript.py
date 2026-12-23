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

"""仅解码已知的 DSH v4 原生消息，拒绝把 headless 输出当作历史。"""

from __future__ import annotations

import json
import re
import struct
from contextlib import suppress
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.driver.session_unit import Child, copy_log, reading_source
from workflow_controller.driver.transcript import (
    Message,
    TranscriptReader,
    absolute_path,
    checked_file,
    content_blocks,
    jsonl_rows,
    object_field,
    result_text,
    same_directory,
    timestamp,
    token_count,
    tool_result,
    tool_use,
    validate_native_id,
)
from workflow_controller.transcript.types import TokenUsage

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

    from workflow_controller.driver.session_unit import SessionUnit
    from workflow_controller.driver.transcript import Role
    from workflow_controller.session.session import Session


def _project_key(cwd: str) -> str:
    """原生目录名按 JavaScript UTF-16 码元转义，最多保留 251 个字符。"""
    slug = re.sub(r"[/\\:]+", "-", cwd).lstrip("-") or "root"
    encoded = "".join(
        chr(code) if re.fullmatch(r"[A-Za-z0-9._-]", chr(code)) else f"~{code:04X}"
        for (code,) in struct.iter_unpack("<H", slug.encode("utf-16-le"))
    )
    return f"--{encoded[:251]}--"


def _events(path: Path, sid: str, cwd: str, parent: str | None = None) -> Iterator[dict]:
    """核对工作区、主会话和连续序号，忽略权限等非消息事件。"""
    for index, row in enumerate(jsonl_rows(path, require_lf=True)):
        kind = row.get("type")
        if index == 0:
            if (
                kind != "session"
                or row.get("version") != 4
                or type(row.get("createdAt")) not in (int, float)
                or row.get("id") != sid
                or not same_directory(row.get("cwd"), cwd)
                or row.get("parentSession") != parent
                or (row.get("origin") == "subagent") != bool(parent)
            ):
                raise ValueError("Invalid DSH v4 session")
            continue
        if (
            not isinstance(kind, str)
            or kind == "session"
            or type(row.get("seq")) is not int
            or type(row.get("time")) not in (int, float)
            or row["seq"] != index - 1
        ):
            raise ValueError("Invalid DSH v4 event sequence")
        yield row


def _messages(path: Path, sid: str, cwd: str) -> Generator[Message]:
    """按步骤关联模型、用量、真实工具结果及本轮结束原因。"""
    provider = model = None
    pending: list[Message] = []
    events = _events(path, sid, cwd)
    calls: dict[str, dict] = {}
    while True:
        try:
            row = next(events)
        except StopIteration:
            break
        except ValueError:
            yield from pending
            raise
        kind = row["type"]
        at = timestamp(row["time"])
        if kind == "request/context":
            info = object_field(row.get("data"), "request context")
            provider, model = info.get("provider"), info.get("model")
        if kind in ("turn/end", "turn/start"):
            if kind == "turn/end":
                reason = object_field(row.get("data"), "turn end").get("reason")
                if isinstance(reason, dict):
                    for i in reversed(range(len(pending))):
                        if pending[i].role == "assistant":
                            pending[i] = replace(pending[i], stop_reason=reason.get("kind"))
                            break
            yield from pending
            pending.clear()
            calls.clear()
        if kind not in ("tool/result", "user/message", "assistant/message", "system/message"):
            continue
        data = object_field(row.get("data"), "data")
        if kind == "tool/result":
            result = object_field(data.get("message"), "tool result")
            block = tool_result(result, key="toolCallId", output="content")
            if isinstance(result.get("isError"), bool):
                block["is_error"] = result["isError"]
            ref = result.get("toolCallId")
            call = calls.get(ref) if isinstance(ref, str) else None
            if call:
                if "is_error" in block:
                    call["state"] = "error" if block["is_error"] else "completed"
                if (
                    call["name"] == "subagent"
                    and not result.get("isError")
                    and (child := _receipt(result))
                ):
                    call["child_session_id"] = child
            record = Message("user", [block], at)
            if pending:
                pending.append(record)
            else:
                yield record
            continue
        role: Role
        if kind == "user/message":
            source = data.get("source")
            source_kind = source.get("kind") if isinstance(source, dict) else source
            if not isinstance(source_kind, str):
                raise ValueError("Invalid DSH source")
            if source_kind not in ("user", "agent-message", "subagent-settled"):
                continue
            msg = data
            role = "system" if source_kind == "subagent-settled" else "user"
        else:
            msg = object_field(data.get("message"), "assistant message")
            role = "system" if kind == "system/message" else "assistant"
            if msg.get("role") != role:
                raise ValueError("Invalid DSH assistant message")
        blocks = []
        for part in content_blocks(msg.get("content")):
            if part["type"] in ("text", "reasoning"):
                if not isinstance(part.get("text"), str):
                    raise ValueError("Invalid DSH text")
                blocks.append(
                    {
                        "type": "thinking" if part["type"] == "reasoning" else "text",
                        "text": part["text"],
                    }
                )
            elif part["type"] == "tool-call" and role == "assistant":
                use = tool_use(part.get("name"), part)
                if "arguments" in part:
                    args = part["arguments"]
                    if isinstance(args, str):
                        with suppress(ValueError):
                            args = json.loads(args)
                    use["input"] = args
                if isinstance(use.get("id"), str):
                    calls[use["id"]] = use
                blocks.append(use)
        usage = None
        if role == "assistant" and data.get("usage") is not None:
            counts = object_field(data["usage"], "DSH usage")
            incoming = token_count(counts, "inputTokens")
            output = token_count(counts, "outputTokens")
            read = token_count(counts, "cacheReadTokens")
            write = token_count(counts, "cacheWriteTokens")
            total = (
                token_count(counts, "totalTokens")
                if counts.get("totalTokens") is not None
                else incoming + output
            )
            usage = TokenUsage(
                total,
                max(0, incoming - read - write) if total == incoming + output else incoming,
                output,
                cache_read=read,
                cache_write=write,
            )
        if blocks or usage:
            record = Message(
                role,
                blocks,
                at,
                id=msg.get("id"),
                model=data.get("model") or model,
                provider_id=data.get("provider") or provider,
                usage=usage,
            )
            if role == "assistant" or pending:
                pending.append(record)
            else:
                yield record
    yield from pending


def _receipt(message: dict) -> str | None:
    """只有原生启动回执提供可核验的子会话 ID。"""
    match = re.match(r"^started subagent ([a-zA-Z0-9_.-]+)\b", result_text(message.get("content")))
    return validate_native_id(match[1]) if match else None


def _children(rows: Iterator[dict]) -> list[Child]:
    """catalog 是身份依据；没有目录事件的版本还可核对调用与启动回执。"""
    children: dict[str, Child] = {}
    dispatch = set()
    for row in rows:
        kind = row["type"]
        if kind not in ("assistant/message", "tool/call", "tool/result", "subagent/catalog"):
            continue
        data = object_field(row.get("data"), "DSH event")
        if kind == "subagent/catalog":
            sid = data.get("childId")
            if isinstance(sid, str):
                children.setdefault(sid, Child(sid))
        elif kind == "tool/call" and data.get("name") == "subagent":
            dispatch.add(data.get("callId"))
        elif kind == "assistant/message":
            msg = object_field(data.get("message"), "DSH assistant")
            for part in content_blocks(msg.get("content")):
                if part["type"] == "tool-call" and part.get("name") == "subagent":
                    dispatch.add(part.get("id"))
        elif kind == "tool/result":
            msg = object_field(data.get("message"), "DSH result")
            call = msg.get("toolCallId")
            if (
                isinstance(call, str)
                and call in dispatch
                and not msg.get("isError")
                and (child := _receipt(msg))
            ):
                children[child] = Child(child, call)
    return list(children.values())


def _log(root: Path, cwd: str, sid: str) -> Path:
    """同一工作区优先读明文，压缩日志使用多帧解压。"""
    if not re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,199}", sid):
        raise ValueError("Invalid DSH id")
    path = root / "sessions" / _project_key(cwd) / sid / "session.v4.jsonl"
    if not path.exists() and not path.is_symlink():
        path = path.with_suffix(".jsonl.zstd")
    return checked_file(root, path)


class DshReader(TranscriptReader):
    """Dsh 原生会话历史。"""

    framework = "dsh"

    def query_path(self, cwd: Path, env: dict[str, str]) -> Path:
        """DSH 启动要求显式根目录。"""
        return absolute_path(env.get("DSH_HOME") or env.get("WFC_DSH_HOME"))

    def _load(
        self, session: Session, native_id: str, path: Path | None, cwd: str
    ) -> Generator[Message]:
        """只使用执行时确认的 DSH 根目录。"""
        cwd = str(absolute_path(cwd))
        root = path or self.query_path(Path(cwd), session.config.env_overrides)
        return _messages(_log(root, cwd, native_id), native_id, cwd)

    def _persist(self, session: Session, unit: SessionUnit, path: Path | None, cwd: str) -> None:
        """写出经验证的未压缩原生日志。"""
        cwd = str(absolute_path(cwd))
        root = path or self.query_path(Path(cwd), session.config.env_overrides)

        def write(sid: str, parent: str | None, target: Path) -> list[Child]:
            """在副本上核验 LF、序号和父子身份。"""
            with reading_source():
                source = _log(root, cwd, sid)
            copy_log(source, target)
            return _children(_events(target, sid, cwd, parent))

        unit.write_tree(write)
