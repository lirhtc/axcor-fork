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

"""Codex 主线程 rollout，以 response_item 为正文，避免重复计入镜像事件。"""

from __future__ import annotations

import json
import re
from contextlib import closing, suppress
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.session_unit import Child, copy_log, reading_source
from workflow_controller.driver.transcript import (
    Message,
    TranscriptReader,
    absolute_path,
    checked_file,
    is_message_role,
    jsonl_rows,
    object_field,
    same_directory,
    timestamp,
    token_count,
    tool_result,
    tool_use,
    validate_native_id,
)
from workflow_controller.transcript.sources import is_main_rollout, resolve_transcript_source
from workflow_controller.transcript.types import TokenUsage

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator
    from pathlib import Path

    from workflow_controller.driver.session_unit import SessionUnit
    from workflow_controller.session.session import Session


def _text(content: Any, kind: str) -> list[dict]:
    """保留各文本片段，不返回加密推理字段。"""
    if isinstance(content, str):
        return [{"type": kind, "text": content}]
    if content is None:
        return []
    if not isinstance(content, list) or not all(isinstance(p, dict) for p in content):
        raise ValueError("Invalid Codex content")
    return [
        {"type": kind, "text": part["text"]}
        for part in content
        if isinstance(part.get("text"), str)
    ]


def _item(item: dict, row: dict) -> Message | None:
    """函数调用和返回按原生 call_id 关联，输出保持完整。"""
    kind = item.get("type")
    if not isinstance(kind, str) or (kind == "message" and "content" not in item):
        raise ValueError("Invalid Codex response item")
    at = timestamp(row.get("timestamp"))
    if (
        kind == "message"
        and is_message_role(item.get("role"))
        and (blocks := _text(item.get("content"), "text"))
    ):
        return Message(item["role"], blocks, at)
    if kind == "reasoning":
        blocks = _text(item.get("content"), "thinking") or _text(item.get("summary"), "thinking")
        if blocks:
            return Message("assistant", blocks, at)
    if kind in ("function_call", "custom_tool_call"):
        use = tool_use(item.get("name"))
        if "call_id" in item:
            use["id"] = item["call_id"]
        if "arguments" in item:
            args = item["arguments"]
            if isinstance(args, str):
                with suppress(ValueError):
                    args = json.loads(args)
            use["input"] = args
        if kind == "custom_tool_call" and "input" in item:
            use["input"] = item["input"]
        use["state"] = item.get("status") or "unknown"
        return Message("assistant", [use], at)
    if kind in ("function_call_output", "custom_tool_call_output"):
        result = tool_result(item, key="call_id", output="output")
        return Message("user", [result], at)
    return None


def _parent(payload: dict) -> str | None:
    """兼容两种 rollout 头中的显式父线程。"""
    parent = payload.get("parent_thread_id")
    for key in ("source", "thread_source"):
        source = payload.get(key)
        sub = source.get("subagent") if isinstance(source, dict) else None
        spawn = sub.get("thread_spawn") if isinstance(sub, dict) else None
        if isinstance(spawn, dict) and spawn.get("parent_thread_id"):
            if parent and parent != spawn["parent_thread_id"]:
                raise ValueError("Conflicting Codex parents")
            parent = spawn["parent_thread_id"]
    return parent


def _rows(
    path: Path, sid: str, cwd: str, *, parent: str | None = None, recover: bool = False
) -> Generator[dict]:
    """重验实际打开的文件；父件和子件都不能拼接其他线程。"""
    seen = -1
    for index, row in enumerate(jsonl_rows(path, recover=recover)):
        if not index:
            header = object_field(row.get("payload"), "session_meta")
            if (
                row.get("type") != "session_meta"
                or header.get("id") != sid
                or _parent(header) != parent
                or (parent is None and not is_main_rollout(header))
                or (parent is not None and header.get("thread_source") == "user")
                or not same_directory(header.get("cwd", cwd), cwd)
            ):
                raise ValueError("Codex rollout identity mismatch")
        elif row.get("type") == "session_meta":
            raise ValueError("Multiple Codex sessions in rollout")
        ordinal = row.get("ordinal")
        if type(ordinal) is int:
            if ordinal <= seen:
                continue
            seen = ordinal
        yield row


def _spawned(output: Any) -> dict:
    """只信任真实 spawn_agent 的 JSON 回执。"""
    if isinstance(output, str):
        with suppress(ValueError):
            output = json.loads(output)
    return output if isinstance(output, dict) else {}


def _children(rows: Iterator[dict]) -> list[Child]:
    """只将 spawn_agent 的真实回执绑定到对应调用。"""
    calls: dict[str, dict] = {}
    children = []
    for row in rows:
        if row.get("type") != "response_item":
            continue
        item = object_field(row.get("payload"), "response_item")
        cid = item.get("call_id")
        if not isinstance(cid, str) or not cid:
            continue
        if item.get("type") == "function_call" and item.get("name") == "spawn_agent":
            args = item.get("arguments")
            if isinstance(args, str):
                with suppress(ValueError):
                    args = json.loads(args)
            if cid in calls:
                raise ValueError("Duplicate Codex spawn ID")
            calls[cid] = args if isinstance(args, dict) else {}
        elif item.get("type") == "function_call_output" and cid in calls:
            output = _spawned(item.get("output"))
            if isinstance(output.get("agent_id"), str) and output["agent_id"]:
                children.append(
                    Child(
                        output["agent_id"],
                        cid,
                        output.get("nickname"),
                        calls[cid].get("agent_type"),
                    )
                )
    return children


def _usage(data: dict) -> TokenUsage:
    """Responses 输入含缓存，输出按原生总数扣除输入和推理。"""
    incoming = token_count(data, "input_tokens")
    read = min(incoming, token_count(data, "cached_input_tokens"))
    write = min(incoming - read, token_count(data, "cache_write_input_tokens"))
    total = (
        token_count(data, "total_tokens")
        if data.get("total_tokens") is not None
        else incoming + token_count(data, "output_tokens")
    )
    reasoning = min(token_count(data, "reasoning_output_tokens"), max(total - incoming, 0))
    return TokenUsage(
        total,
        incoming - read - write,
        max(0, total - incoming - reasoning),
        reasoning,
        read,
        write,
        input_messages_tokens=incoming,
    )


def _terminal(block: dict, call: dict, streams: dict, polls: dict, results: dict) -> bool:
    """按终端 ID 拼接交错的输出块，非终端返回和孤立轮询保留原形。"""
    text = block.get("content")
    if not isinstance(text, str) or call["name"] not in ("exec_command", "write_stdin"):
        return False
    header, sep, body = text.partition("\nOutput:\n")
    if not sep or not text.startswith("Chunk ID: "):
        return False
    running = re.search(r"(?m)^Process running with session ID (\d+)", header)
    exit_code = re.search(r"(?m)^Process exited with code (-?\d+)", header)
    cid = block["tool_use_id"]
    owner = polls.get(cid)
    if owner:
        original = results[owner["id"]]
        chars = call["input"].get("chars")
        original["content"] += (f"[stdin] {chars}\n" if chars else "") + body
        block = original
        call = owner
    elif call["name"] == "exec_command":
        block["content"] = body
        results[cid] = block
    else:
        return False
    if running:
        if running[1] in streams and streams[running[1]] is not call:
            raise ValueError("Duplicate active terminal ID")
        streams[running[1]] = call
        call["terminal_id"] = running[1]
        call["state"] = "running"
    if exit_code:
        code = int(exit_code[1])
        call.update(exit_code=code, state="error" if code else "completed")
        block["is_error"] = bool(code)
        if owner:
            streams.pop(str(owner["terminal_id"]), None)
    return owner is not None


def _messages(path: Path, native_id: str, cwd: str) -> Generator[Message]:
    """保留原始 item 边界，延迟交付以回填乱序返回、终端状态与分桶用量。"""
    messages: list[Message] = []
    calls: dict[str, dict] = {}
    polls: dict[str, dict] = {}
    streams: dict[str, dict] = {}
    results: dict[str, dict] = {}
    positions: dict[str, int] = {}
    model = provider = None
    pending = None
    poll = None
    has_mirror = False
    for row in _rows(path, native_id, cwd, recover=True):
        kind = row.get("type")
        item = row.get("payload")
        if kind == "session_meta":
            provider = object_field(item, "session_meta").get("model_provider")
        elif kind == "turn_context":
            model = object_field(item, "turn_context").get("model")
            pending = poll = None
        elif kind == "event_msg" and isinstance(item, dict):
            has_mirror |= item.get("type") in ("agent_message", "user_message")
        elif kind == "token_usage_record":
            data = object_field(item, "usage record").get("usage")
            if pending is not None and data:
                usage = _usage(object_field(data, "usage"))
                previous = messages[pending].usage
                if poll and previous:
                    usage.output += previous.output
                    usage.reasoning += previous.reasoning
                    usage.total = usage.input_messages_tokens + usage.output + usage.reasoning
                messages[pending] = replace(messages[pending], usage=usage)
            pending = poll = None
        elif kind == "response_item":
            item = object_field(item, "response_item")
            message = _item(item, row)
            if not message:
                continue
            block = message.content[0]
            if message.role == "assistant":
                pending = len(messages)
                poll = None
                if block["type"] == "tool_use" and isinstance(cid := block.get("id"), str):
                    if cid in calls:
                        raise ValueError("Duplicate Codex tool call ID")
                    calls[cid] = block
                    args = block.get("input")
                    if block["name"] == "write_stdin" and isinstance(args, dict):
                        owner = streams.get(str(args.get("session_id")))
                        if owner:
                            polls[cid] = owner
                            pending = positions[owner["id"]]
                            poll = owner
                            continue
                    positions[cid] = pending
            elif block["type"] == "tool_result":
                ref = block.get("tool_use_id")
                call = calls.get(ref) if isinstance(ref, str) else None
                if call and call["name"] == "spawn_agent":
                    output = _spawned(block.get("content"))
                    if output.get("agent_id"):
                        call["child_session_id"] = validate_native_id(output["agent_id"])
                if call and _terminal(block, call, streams, polls, results):
                    continue
            else:
                pending = poll = None
            messages.append(replace(message, id=item.get("id"), model=model, provider_id=provider))
    if has_mirror and not messages:
        raise ValueError("Unsupported event-only Codex rollout")
    yield from messages


def _root(session: Session, path: Path | None, cwd: str) -> Path:
    """只允许已存订阅根或工作区下的固定目录。"""
    if path is not None:
        raise ValueError("Unexpected Codex source override")
    binding = session.config.codex_subscription_home
    root = absolute_path(binding) if binding is not None else absolute_path(cwd) / ".codex"
    if root.is_symlink() or (root / "sessions").is_symlink():
        raise ValueError("Unsafe Codex home")
    return root


def _rollout(root: Path, sid: str, cwd: str) -> Path:
    """主线程按同一定位策略取最新候选。"""
    source = resolve_transcript_source(
        sid, runtime="codex_cli", cwd=cwd, codex_subscription_home=str(root)
    )
    if source is None:
        raise ValueError("Missing Codex rollout")
    return checked_file(root, source.path)


class CodexReader(TranscriptReader):
    """Codex 原生会话历史。"""

    framework = "codex"

    def _load(
        self, session: Session, native_id: str, path: Path | None, cwd: str
    ) -> Generator[Message]:
        """重用既有主线程定位。"""
        return _messages(_rollout(_root(session, path, cwd), native_id, cwd), native_id, cwd)

    def _persist(self, session: Session, unit: SessionUnit, path: Path | None, cwd: str) -> None:
        """保留原件，在同一订阅目录内按真实派发核对子头。"""
        with reading_source():
            root = _root(session, path, cwd)
            main = _rollout(root, unit.sid, cwd)
        candidates: list[Path] | None = None

        def write(sid: str, parent: str | None, target: Path) -> list[Child]:
            """子文件按头内的父 ID 筛选，拒绝不唯一的代次。"""
            nonlocal candidates
            source = main
            if parent:
                if candidates is None:
                    with reading_source():
                        candidates = list((root / "sessions").rglob("rollout-*.jsonl"))
                matches = []
                for candidate in candidates:
                    if not candidate.name.endswith(f"-{sid}.jsonl"):
                        continue
                    try:
                        candidate = checked_file(root, candidate)
                        with closing(_rows(candidate, sid, cwd, parent=parent)) as rows:
                            next(rows)
                        matches.append(candidate)
                    except (OSError, ValueError):
                        continue
                if len(matches) != 1:
                    raise ValueError("Missing or ambiguous child rollout")
                source = matches[0]
            copy_log(source, target)
            return _children(_rows(target, sid, cwd, parent=parent, recover=True))

        unit.write_tree(write, suffix=".native")
