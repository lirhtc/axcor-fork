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

"""将单个 Codex 主线程 rollout 解析为有序的会话消息。"""

from __future__ import annotations

from collections import Counter, defaultdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.codex.rollout_lineage import history_segments
from workflow_controller.driver.codex.rollout_parser import (
    RolloutItem,
    ToolResult,
    history_item,
    json_text,
)
from workflow_controller.driver.transcript_types import RawInteraction, TokenUsage, ToolCallInfo

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path


def _timestamp(value: object) -> tuple[str, int | None]:
    """保留 ISO 时间并换算为毫秒，缺失时不使用导出时间。"""
    try:
        if isinstance(value, str):
            dt = datetime.fromisoformat(value)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            return value, round(dt.timestamp() * 1000)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return datetime.fromtimestamp(value / 1000, UTC).isoformat(), int(value)
    except (ValueError, OverflowError, OSError):
        pass
    return "", None


def _usage(usage: object) -> TokenUsage | None:
    """只取本次用量，Codex 的 input_tokens 已包含缓存命中。"""
    if not usage:
        return None
    if not isinstance(usage, dict):
        raise ValueError("Invalid Codex token usage")
    inp = usage.get("input_tokens") or 0
    out = usage.get("output_tokens") or 0
    return TokenUsage(
        input=inp,
        output=out,
        total=usage.get("total_tokens") or inp + out,
        reasoning=usage.get("reasoning_output_tokens") or 0,
        cache_read=usage.get("cached_input_tokens") or 0,
        cache_write=usage.get("cache_write_input_tokens") or 0,
        input_messages_tokens=inp,
    )


def _complete(call: ToolCallInfo, result: ToolResult) -> None:
    """从合并后的结果填入全文，错误摘要优先保留显式错误。"""
    call.state = result.state
    call.result_json = json_text(result.output)
    call.error_type = result.error_type
    call.error_message = result.error_message
    if call.state == "error" and not call.error_message and call.result_json:
        call.error_message = call.result_json[:200]


def _message(item: RolloutItem) -> tuple[str, str, bool] | None:
    """兼容 response_item、旧版 event_msg 和完成事件里的消息。"""
    kind = item.kind
    thinking = kind in ("reasoning", "agent_reasoning", "Reasoning")
    if not thinking and kind not in (
        "message",
        "user_message",
        "agent_message",
        "AgentMessage",
        "UserMessage",
    ):
        return None
    role = item.data.get("role") or (
        "user" if kind in ("user_message", "UserMessage") else "assistant"
    )
    text = item.text
    return (role, text, thinking) if text else None


class _TurnMessages:
    """仅在本轮的不同通道之间配对消息，每个通道重复的第 N 条独立保留。"""

    def __init__(self) -> None:
        self._text_counts: Counter[tuple[str, str, bool, str]] = Counter()
        self._id_counts: Counter[tuple[str, str, bool]] = Counter()
        self._by_text: dict[tuple[str, bool, str], list[RawInteraction]] = defaultdict(list)
        self._by_id: dict[tuple[str, bool, int], RawInteraction] = {}

    def merge(self, row: RawInteraction, item: RolloutItem) -> bool:
        """优先比较助手 ID，用户消息的两个通道可能使用不同 ID。"""
        thinking = row.reasoning is not None
        key = (row.role, thinking, row.content or "")
        copies = self._by_text[key]
        position = (item.channel, *key)
        index = self._text_counts[position]
        self._text_counts[position] += 1
        prior = copies[index] if index < len(copies) else None
        if row.role == "assistant" and row.id:
            id_position = (item.channel, row.id, thinking)
            identity = (row.id, thinking, self._id_counts[id_position])
            self._id_counts[id_position] += 1
            if prior and prior.id:
                prior = None
            prior = self._by_id.get(identity, prior)
            self._by_id[identity] = prior or row
        if prior is None:
            copies.append(row)
            # 两个通道的同文消息 ID 冲突时，当前通道已经读到新增的这一条。
            self._text_counts[position] = len(copies)
            return False
        prior.id = prior.id or row.id
        if row.time_info and (
            not prior.time_info
            or row.latency is not None
            or (prior.latency is None and type(item.data.get("started_at_ms")) is int)
        ):
            prior.timestamp = row.timestamp
            prior.time_info = row.time_info
            prior.latency = row.latency
        return True


def read_rollout(path: Path, sid: str) -> list[RawInteraction]:
    """按继承顺序读取各段，工具调用和累计用量只在所属物理文件内关联。"""
    return [
        row for meta, items in history_segments(path, sid) for row in _read_segment(meta, items)
    ]


def _read_segment(meta: dict[str, Any], items: Iterator[RolloutItem]) -> list[RawInteraction]:
    """将一段可见历史转为消息，按调用 ID 回填工具结果。"""
    model = meta.get("model")
    provider = meta.get("model_provider")
    rows: list[RawInteraction] = []
    calls: dict[str, ToolCallInfo] = {}
    results: dict[str, ToolResult] = {}
    orphan_rows: dict[str, int] = {}
    echoes = _TurnMessages()
    last_assistant: RawInteraction | None = None
    previous_total = None
    for record in items:
        item = history_item(record)
        channel, kind, data = item.channel, item.kind, item.data
        if channel == "turn_context":
            model = data.get("model") or model
            provider = data.get("model_provider") or provider
            continue
        if kind in ("task_started", "task_complete", "turn_aborted"):
            if last_assistant and kind != "task_started":
                last_assistant.finish_reason = (
                    "cancelled" if kind == "turn_aborted" else "completed"
                )
            last_assistant = None
            echoes = _TurnMessages()
            continue
        if kind in ("token_count", "token_usage_record"):
            # 同一步骤可能同时写独立用量记录和 token_count，按累计快照去重。
            if kind == "token_usage_record":
                total, usage = data.get("thread_token_usage"), data.get("usage")
            else:
                info = data.get("info") or {}
                if not isinstance(info, dict):
                    raise ValueError("Invalid Codex token count")
                total, usage = info.get("total_token_usage"), info.get("last_token_usage")
            if last_assistant and (not total or total != previous_total):
                last_assistant.usage = _usage(usage) or last_assistant.usage
            previous_total = total or previous_total
            continue

        timestamp, at = _timestamp(item.timestamp)
        role = "assistant"
        content = reasoning = None
        tool_calls = None
        row_index = None
        if message := _message(item):
            role, text, thinking = message
            if thinking:
                reasoning = text
                content = f"<thinking>{text}</thinking>"
            else:
                content = text
        elif kind == "function_call_output" and not item.call_id:
            # 协议允许没有 ID 的独立输出，不将多条这样的记录合并到空键。
            role = "tool"
            unlinked = ToolCallInfo(
                tool_name=item.tool_name, completed_ms=data.get("completed_at_ms", at)
            )
            _complete(unlinked, item.tool_result())
            tool_calls = [unlinked]
        elif item.is_tool_call or item.is_tool_result:
            call_id = item.call_id
            if not isinstance(call_id, str) or not call_id:
                raise ValueError("Missing Codex tool call ID")
            call = calls.get(call_id)
            if item.is_tool_call:
                row_index = orphan_rows.pop(call_id, None)
                if call is not None and row_index is None:
                    continue
                call = call or ToolCallInfo(tool_call_id=call_id, state="pending")
                call.tool_name = item.tool_name or call.tool_name
                if item.arguments is not None:
                    call.args_json = json_text(item.arguments)
                if call.started_ms is None:
                    call.started_ms = at
            else:
                # 部分历史只包含工具结果，保留结果且不伪造调用时间。
                if call is None:
                    role = "tool"
                    orphan_rows[call_id] = len(rows)
                    call = ToolCallInfo(
                        tool_call_id=call_id, tool_name=item.tool_name, state="unknown"
                    )
                native = channel == "item_completed"
                if native and item.tool_name and record.kind != "FunctionCallOutput":
                    call.tool_name = call.tool_name or item.tool_name
                    if call.args_json is None:
                        call.args_json = json_text(item.arguments)
                    if call_id in orphan_rows:
                        role = "assistant"
                        if call_id in calls:
                            row_index = orphan_rows[call_id]
                result = item.tool_result()
                previous = results.get(call_id)
                results[call_id] = (
                    result.merge(previous, prefer_current=native) if previous else result
                )
                if call.started_ms is None:
                    call.started_ms = data.get("started_at_ms")
                if native or result.command or call.completed_ms is None:
                    completed = data.get("completed_at_ms")
                    call.completed_ms = completed if completed is not None else at
                if call_id in calls and row_index is None:
                    continue
            calls[call_id] = call
            tool_calls = [call]
        else:
            continue
        start = data.get("started_at_ms")
        end = data.get("completed_at_ms")
        if type(start) is int:
            timestamp, at = _timestamp(start)
        time_info = {"created": at} if at is not None else None
        latency = None
        if time_info is not None and type(end) is int and end >= time_info["created"]:
            time_info["completed"] = end
            latency = end - time_info["created"]
        row = RawInteraction(
            role=role,
            id=data.get("id"),
            timestamp=timestamp,
            time_info=time_info,
            latency=latency,
            model=model,
            model_id=model,
            provider_id=provider,
            content=content,
            reasoning=reasoning,
            tool_calls=tool_calls,
        )
        if message and echoes.merge(row, item):
            continue
        if row_index is None:
            rows.append(row)
        else:
            rows[row_index] = row
        if role in ("assistant", "user"):
            last_assistant = row if role == "assistant" else None
    for call_id, result in results.items():
        _complete(calls[call_id], result)
    return rows
