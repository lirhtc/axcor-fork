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

"""Claude CLI、SDK 及兼容捕获的 JSONL 会话读取。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.claude.sources import claude_config_dirs, claude_project_key
from workflow_controller.driver.transcript.jsonl import (
    fill_tool_summaries,
    iter_jsonl,
    timestamp_ms,
    utc_from_ms,
)
from workflow_controller.driver.transcript.types import (
    RawInteraction,
    Text,
    TokenUsage,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Mapping
    from pathlib import Path

    from workflow_controller.driver.transcript.types import Part


def _blocks(content: object, ms: int | None) -> Iterator[Text | ToolUse | ToolResult]:
    """逐块保留原顺序，跨行工具结果用原始调用 ID 配对。"""
    if isinstance(content, str):
        yield Text(content, at_ms=ms)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            match block.get("type"):
                case "text":
                    yield Text(str(block.get("text") or ""), at_ms=ms)
                case "thinking":
                    yield Text(str(block.get("thinking") or ""), "reasoning", at_ms=ms)
                case "tool_use":
                    yield ToolUse(
                        str(block.get("id") or ""),
                        str(block.get("name") or ""),
                        block.get("input", {}),
                        at_ms=ms,
                    )
                case "tool_result":
                    yield ToolResult(
                        str(block.get("tool_use_id") or ""),
                        block.get("content"),
                        "error" if block.get("is_error") else "ok",
                        at_ms=ms,
                    )


def _usage(raw: object, cost: float | None = None) -> TokenUsage | None:
    """区分未报告和零用量，兼容导出的可空缓存计数。"""
    if not isinstance(raw, dict) or not raw:
        return TokenUsage(cost=cost) if cost is not None else None

    def count(key: str) -> int | None:
        """仅读取非负整数计量值。"""
        value = raw.get(key)
        return value if type(value) is int and value >= 0 else None

    inp = count("input_tokens")
    out = count("output_tokens")
    read = count("cache_read_input_tokens")
    write = count("cache_creation_input_tokens")
    context = None if inp is read is write is None else (inp or 0) + (read or 0) + (write or 0)
    return TokenUsage(
        input=inp,
        output=out,
        cache_read=read,
        cache_write=write,
        total=context + out if context is not None and out is not None else None,
        context_tokens=context,
        input_messages_tokens=context,
        cost=cost,
    )


def list_sessions(
    directory: str = "", *, env: Mapping[str, str] | None = None, scan_user_homes: bool = False
) -> list[TranscriptMeta]:
    """只列出主会话。未指定目录时取最近修改的 200 个文件。"""
    files: dict[Path, int] = {}
    for config in claude_config_dirs(env, scan_user_homes=scan_user_homes):
        root = config / "projects"
        if directory:
            root = root / claude_project_key(directory)
        try:
            for path in root.glob("*.jsonl" if directory else "*/*.jsonl"):
                if path.is_file():
                    files[path.resolve()] = path.stat().st_mtime_ns
        except OSError:
            continue
    result = []
    paths = sorted(files, key=files.__getitem__, reverse=True)
    for path in paths if directory else paths[:200]:
        try:
            meta = _read(path, path.stem, summary_only=True).meta
        except (OSError, ValueError):
            continue
        result.append(
            replace(
                meta,
                title=meta.title[:80],
                directory=meta.directory or directory or path.parent.name.replace("-", "/"),
            )
        )
    return result


def _join_text(parts: Iterable[Part], kind: str) -> str:
    """单条消息和同 ID 的相邻分块沿用同一文本分隔规则。"""
    return "\n".join(p.value for p in parts if isinstance(p, Text) and p.kind == kind)


def _interaction(row: dict[str, Any]) -> RawInteraction | None:
    """将原生消息解码为带时间和消息 ID 的有序片段。"""
    role = row.get("type")
    if role not in ("assistant", "user", "system", "result"):
        return None
    message = row.get("message")
    msg = message if isinstance(message, dict) else {}
    content = row.get("result") if role == "result" else msg.get("content", row.get("content"))
    ms = timestamp_ms(row.get("timestamp"))
    parts = tuple(_blocks(content, ms))
    usage = (
        None
        if role == "result"
        else _usage(msg.get("usage", row.get("usage")), row.get("cost_usd"))
    )
    if not parts and not usage and not msg.get("stop_reason"):
        return None
    text = _join_text(parts, "text")
    if role == "user" and (
        "Base directory for this skill" in text
        or "<skill-format>" in text
        or text.startswith(("Launching skill:", "Launching skill "))
    ):
        role = "system"
    model = msg.get("model")
    finish = msg.get("stop_reason") or row.get("stopReason") or row.get("subtype")
    duration = row.get("duration_ms")
    if type(duration) is not int or duration < 0:
        duration = None
    return RawInteraction(
        role=role,
        id=msg.get("id") or row.get("uuid"),
        parts=parts,
        content=text or None,
        reasoning=_join_text(parts, "reasoning") or None,
        timestamp=utc_from_ms(ms).isoformat() if ms is not None else "",
        time_info={"created": ms} if ms is not None else None,
        model=model,
        model_id=model,
        usage=usage,
        latency=duration,
        finish_reason=finish,
        state="failed" if row.get("is_error") else "completed" if finish else "unknown",
    )


def _append_message(interactions: list[RawInteraction], msg: RawInteraction) -> None:
    """仅合并相邻同 ID 的助手片段，不能跨过用户或工具结果。"""
    if (
        msg.role == "assistant"
        and msg.id
        and interactions
        and interactions[-1].role == "assistant"
        and interactions[-1].id == msg.id
    ):
        prev = interactions[-1]
        prev.parts += msg.parts
        prev.content = _join_text(prev.parts, "text") or None
        prev.reasoning = _join_text(prev.parts, "reasoning") or None
        prev.usage = msg.usage or prev.usage
        prev.finish_reason = msg.finish_reason or prev.finish_reason
        prev.latency = msg.latency if msg.latency is not None else prev.latency
        prev.model = prev.model_id = msg.model or prev.model
        if msg.state != "unknown":
            prev.state = msg.state
    else:
        interactions.append(msg)


def _read(path: Path, native_id: str, *, summary_only: bool) -> Transcript:
    """逐行解析原生文件，列表只读到首个有效标题和模型为止。"""
    title = directory = model = ""
    cumulative = None
    interactions: list[RawInteraction] = []
    for row in iter_jsonl(path, allow_comments=True):
        if row.get("sessionId") and row["sessionId"] != native_id:
            raise ValueError("Claude session ID mismatch")
        directory = directory or str(row.get("cwd") or "")
        if not title or not model:
            message = row.get("message")
            if isinstance(message, dict):
                if not title and row.get("type") == "user":
                    title = "".join(
                        part.value
                        for part in _blocks(message.get("content"), None)
                        if isinstance(part, Text) and part.kind == "text"
                    ).strip()
                if not model and row.get("type") == "assistant":
                    model = str(message.get("model") or "")
        if summary_only:
            if title and model:
                break
            continue
        if row.get("type") == "result":
            # result 报告的是累计用量，不能当作额外一步或当前上下文。
            total = _usage(row.get("usage"), row.get("total_cost_usd"))
            if total:
                cumulative = replace(total, context_tokens=None, input_messages_tokens=None)
        if (msg := _interaction(row)) is not None:
            _append_message(interactions, msg)
    stat = path.stat()
    meta = TranscriptMeta(
        native_id,
        title,
        directory,
        model,
        "claude_code",
        created_ms=stat.st_ctime_ns // 1_000_000,
        updated_ms=stat.st_mtime_ns // 1_000_000,
        cumulative_usage=cumulative,
    )
    fill_tool_summaries(interactions)
    return Transcript(meta, interactions)


def load_transcript(path: Path, native_id: str) -> Transcript:
    """读取完整会话，工具结果保留在其原始消息中。"""
    return _read(path, native_id, summary_only=False)
