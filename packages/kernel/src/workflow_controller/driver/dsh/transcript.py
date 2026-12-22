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

"""只读解析显式指定的 DSH headless NDJSON，保留原始工具结果与可选计量值。"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Literal

from workflow_controller.driver.transcript.jsonl import (
    fill_tool_summaries,
    interaction,
    iter_jsonl,
    timestamp_ms,
)
from workflow_controller.driver.transcript.types import (
    RawInteraction,
    StepFinish,
    Text,
    TokenUsage,
    ToolResult,
    ToolUse,
    Transcript,
    TranscriptMeta,
)

if TYPE_CHECKING:
    from pathlib import Path

_STATUS: dict[str, Literal["ok", "error", "cancelled", "unknown"]] = {
    "completed": "ok",
    "ok": "ok",
    "success": "ok",
    "error": "error",
    "failed": "error",
    "cancelled": "cancelled",
    "canceled": "cancelled",
}


def _usage(raw: object) -> TokenUsage | None:
    """保留 DSH 报告的零值，缺少的字段留空。"""
    if not isinstance(raw, dict) or not raw:
        return None
    return TokenUsage(
        input=raw.get("inputTokens"),
        output=raw.get("outputTokens"),
        context_tokens=raw.get("inputTokens"),
        total=raw.get("totalTokens"),
        cache_read=raw.get("cacheReadTokens"),
        cache_write=raw.get("cacheWriteTokens"),
        reasoning=raw.get("reasoningTokens"),
    )


def _error(value: Any) -> str:
    """从结构化错误中取可读的原因。"""
    if isinstance(value, dict):
        value = value.get("reason") or value.get("message") or value.get("code") or value
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def _tool(record: dict[str, Any], at: int | None) -> ToolUse | ToolResult:
    """用 callId 配对，原生结果可为任意 JSON 值。"""
    call_id = record.get("callId")
    if not isinstance(call_id, str) or not call_id:
        raise ValueError("Missing DSH tool callId")
    if record["type"] == "tool_call":
        return ToolUse(call_id, str(record.get("tool") or ""), record.get("input", {}), at_ms=at)
    error = record.get("error")
    return ToolResult(
        call_id,
        record.get("result"),
        "error" if error else _STATUS.get(str(record.get("status")), "unknown"),
        truncated=bool(record.get("truncated")),
        error=_error(error) if error else None,
        at_ms=at,
    )


def load_transcript(path: Path, native_id: str) -> Transcript:
    """读取一份明确归属的捕获，turn_end 和 final 共同表示一次结束。"""
    rows: list[RawInteraction] = []
    directory = model = ""
    identified = text_seen = False
    turn_start = 0
    end: str | None = None
    first_ms = last_ms = None

    def finish_turn() -> None:
        """末尾的 final 可能才含正文，收到完整一轮后只标记一次。"""
        if end is not None and len(rows) > turn_start:
            rows[-1].finish_reason = end
            rows[-1].state = "failed" if end == "error" else end

    for record in iter_jsonl(path):
        kind = record.get("type")
        if not isinstance(kind, str) or not kind:
            raise ValueError("Missing DSH record type")
        if kind == "session" or "sessionId" in record:
            if not native_id or record.get("sessionId") != native_id:
                raise ValueError("DSH session ID mismatch")
            identified = True
        at = timestamp_ms(record.get("timestamp"))
        if at is not None:
            first_ms = at if first_ms is None else first_ms
            last_ms = at
        if kind == "session":
            directory = record.get("cwd") or directory
            model = record.get("model") or model
            continue
        phase = record.get("phase") if kind == "status" else None
        if phase == "turn_start":
            finish_turn()
            turn_start = len(rows)
            text_seen = False
            end = None
            continue
        role = "assistant"
        part: Text | ToolUse | ToolResult | StepFinish
        if kind in ("text", "thinking", "user") or (kind == "final" and not text_seen):
            text = record.get("text")
            if isinstance(text, str) and text:
                text_seen |= kind in ("text", "final")
                role = "user" if kind == "user" else "assistant"
                part = Text(text, "reasoning" if kind == "thinking" else "text", at_ms=at)
                rows.append(interaction(role, (part,), model, at, record.get("id")))
        elif kind in ("tool_call", "tool_result"):
            part = _tool(record, at)
            role = "tool" if isinstance(part, ToolResult) else "assistant"
            rows.append(interaction(role, (part,), model, at, record.get("id")))
        elif phase == "step_end":
            part = StepFinish(_usage(record.get("usage")), at_ms=at)
            rows.append(interaction(role, (part,), model, at, record.get("id")))
        if end is None and (phase == "turn_end" or kind in ("final", "error")):
            reason = record.get("reason")
            if kind == "error":
                reason = {"kind": "error", "error": record.get("message")}
            if kind == "final" and reason is None:
                reason = {"kind": "completed"}
            if not isinstance(reason, dict) or not reason.get("kind"):
                raise ValueError("Missing DSH turn reason")
            end = reason["kind"]
            if end == "error":
                error = Text(_error(reason.get("error") or reason), at_ms=at)
                rows.append(interaction("system", (error,), model, at, record.get("id")))
    finish_turn()
    if not identified:
        raise ValueError("Missing DSH session ID")
    meta = TranscriptMeta(
        native_id=native_id,
        directory=directory,
        model=model,
        agent="dsh",
        created_ms=first_ms,
        updated_ms=last_ms,
    )
    fill_tool_summaries(rows)
    return Transcript(meta, rows)
