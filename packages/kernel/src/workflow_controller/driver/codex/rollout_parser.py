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

"""逐条解析 Codex rollout，进度和历史读取共用，不持有跨记录状态。"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any


def content_text(content: object) -> str:
    """按原顺序提取文本块，不截断工具输出。"""
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    return "\n".join(str(b["text"]) for b in content if isinstance(b, dict) and b.get("text"))


def json_text(value: object) -> str | None:
    """原始字符串保持不变，结构化参数或输出按 JSON 保留。"""
    return (
        value if value is None or isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    )


def infer_output_error(text: str, *, is_command: bool) -> bool | None:
    """从真实输出内容推断失败态，无法判定时返回未知。"""
    if is_command:
        match = re.search(r"Process exited with code (-?\d+)", text)
        if match is not None:
            return int(match.group(1)) != 0
    for line in text.splitlines():
        try:
            output = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(output, dict) and output.get("error") is not None:
            return True
    return None


@dataclass(slots=True)
class ToolResult:
    """同一次调用的协议结果和命令完成事件可以按任意顺序到达。"""

    command: bool
    output: Any
    state: str
    error_type: str | None = None
    error_message: str | None = None

    def merge(self, previous: ToolResult, *, prefer_current: bool = False) -> ToolResult:
        """命令记录优先，缺少的状态、输出和错误详情由另一条记录补齐。"""
        first, second = (self, previous) if self.command or prefer_current else (previous, self)
        state = first.state if first.state != "unknown" else second.state
        return ToolResult(
            command=first.command,
            output=first.output if first.output is not None else second.output,
            state=state,
            error_type=(first.error_type or second.error_type) if state == "error" else None,
            error_message=(first.error_message or second.error_message)
            if state == "error"
            else None,
        )


@dataclass(frozen=True, slots=True)
class RolloutItem:
    """保留原始通道以便区分同一条消息的不同上报形式。"""

    channel: str
    kind: str | None
    data: dict[str, Any]
    timestamp: object

    @property
    def call_id(self) -> str:
        """协议调用用 call_id，命令完成消息用 id。"""
        if self.kind == "CommandExecution":
            return self.data.get("id") or self.data.get("call_id") or ""
        return self.data.get("call_id") or self.data.get("id") or ""

    @property
    def tool_name(self) -> str:
        """获取原生工具名。"""
        return str(self.data.get("name") or "")

    @property
    def arguments(self) -> Any:
        """原样保留函数的 JSON 参数字符串或自定义工具输入。"""
        value = self.data.get("arguments")
        return self.data.get("input") if value is None else value

    def input_dict(self) -> dict[str, Any]:
        """进度协议要求字典参数，非对象和无效 JSON 保留原值。"""
        value = self.arguments
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except json.JSONDecodeError:
                return {"arguments": value}
        return value if isinstance(value, dict) else {"arguments": value}

    @property
    def is_tool_call(self) -> bool:
        """内置和自定义工具共享调用协议。"""
        return self.kind in ("function_call", "custom_tool_call")

    @property
    def is_tool_result(self) -> bool:
        """协议输出和命令事件都可以给出工具结果。"""
        return (
            self.kind in ("function_call_output", "custom_tool_call_output")
            or self.is_command_result
        )

    @property
    def is_command_result(self) -> bool:
        """识别新旧两种命令完成记录。"""
        return self.kind in ("CommandExecution", "exec_command_end")

    @property
    def output(self) -> Any:
        """命令完成记录优先使用合并输出，协议结果保留原始类型。"""
        value = self.data.get("output")
        if not self.is_command_result and value is not None:
            return value
        return (
            self.data.get("aggregated_output")
            or self.data.get("stdout")
            or self.data.get("stderr")
            or value
            or None
        )

    @property
    def status(self) -> str:
        """不同版本的状态名大小写不同。"""
        return str(self.data.get("status") or "").lower()

    def tool_result(self) -> ToolResult:
        """只采信记录中的状态、错误和退出码，文本推断留给实时展示。"""
        code = self.data.get("exit_code")
        status = self.status
        error = self.data.get("error") or self.data.get("error_message")
        if status in ("cancelled", "canceled", "interrupted"):
            state = "cancelled"
        elif (
            error
            or self.data.get("error_type")
            or status in ("failed", "declined", "error")
            or code not in (None, 0, "0")
        ):
            state = "error"
        elif status in ("completed", "ok") or code in (0, "0"):
            state = "completed"
        else:
            state = "unknown"
        result = ToolResult(self.is_command_result, self.output, state)
        if state == "error":
            result.error_type = self.data.get("error_type")
            if isinstance(error, dict):
                result.error_type = error.get("type") or result.error_type
                error = error.get("message")
            message = error or self.data.get("error_message") or self.data.get("stderr")
            result.error_message = str(message)[:200] if message else None
        return result

    @property
    def text(self) -> str:
        """跳过空白正文，兼容摘要、旧版消息和纯文本完成事件。"""
        for key in ("content", "summary", "message", "text"):
            text = content_text(self.data.get(key))
            if text.strip():
                return text
        return ""


def history_item(item: RolloutItem) -> RolloutItem:
    """历史中可能只有完成快照。保留原生参数和结果供读取器与协议镜像合并。"""
    if item.channel != "item_completed":
        return item
    data = item.data
    kind = item.kind
    if kind == "Reasoning":
        parts = []
        for key in ("summary_text", "raw_content"):
            values = data.get(key)
            if isinstance(values, list):
                text = "\n".join(v for v in values if isinstance(v, str) and v.strip())
                if text and text not in parts:
                    parts.append(text)
        if parts:
            data = {**data, "content": "\n".join(parts)}
    elif kind == "Plan":
        kind = "AgentMessage"
    elif kind == "FunctionCallOutput":
        kind = "function_call_output"
    elif kind == "CommandExecution":
        args: dict[str, Any] = {
            k: data[k] for k in ("command", "cwd", "interaction_input") if k in data
        }
        data = {**data, "name": "exec_command", "arguments": args or None}
    elif kind == "McpToolCall":
        name = f"mcp__{data.get('server', '')}__{data.get('tool', '')}"
        result = data.get("result")
        data = {**data, "name": name, "output": result}
        if isinstance(result, dict) and (result.get("isError") or result.get("is_error")):
            data["status"] = "failed"
        kind = "function_call_output"
    elif kind == "DynamicToolCall":
        data = {**data, "name": data.get("tool"), "output": data.get("content_items")}
        if data.get("success") is False:
            data["status"] = "failed"
        kind = "function_call_output"
    elif kind == "CollabAgentToolCall":
        args = {
            k: data[k]
            for k in (
                "sender_thread_id",
                "receiver_thread_ids",
                "prompt",
                "model",
                "reasoning_effort",
            )
            if k in data
        }
        data = {
            **data,
            "name": data.get("tool"),
            "arguments": args,
            "output": data.get("agents_states"),
        }
        kind = "function_call_output"
    elif kind in ("WebSearch", "ImageView"):
        search = kind == "WebSearch"
        keys = ("query", "action") if search else ("path", "environment_id")
        data = {
            **data,
            "name": "web_search" if search else "view_image",
            "arguments": {k: data[k] for k in keys if k in data},
            "output": data.get("results"),
            "status": data.get("status", "completed"),
        }
        kind = "function_call_output"
    else:
        return item
    return RolloutItem(item.channel, kind, data, item.timestamp)


def decode_record(line: bytes) -> dict[str, Any]:
    """解码完整的增量行，供进度读取器先按原始序号去重。"""
    record = json.loads(line)
    if not isinstance(record, dict):
        raise ValueError("Invalid Codex rollout record")
    return record


def belongs_to_thread(record: dict[str, Any], thread_id: str | None) -> bool:
    """在消费序号前过滤外部线程。会话头必须交给读取器逐次校验。"""
    if thread_id is None or record.get("type") == "session_meta":
        return True
    if (
        record.get("session_id", thread_id) != thread_id
        or record.get("thread_id", thread_id) != thread_id
    ):
        return False
    data = record.get("payload")
    if not isinstance(data, dict):
        return True
    if data.get("thread_id", thread_id) != thread_id:
        return False
    item = data.get("item") if data.get("type") == "item_completed" else None
    return not isinstance(item, dict) or item.get("thread_id", thread_id) == thread_id


def parse_record(record: dict[str, Any], *, thread_id: str | None = None) -> RolloutItem | None:
    """展开一行原生记录，保留外层通道和时间信息。"""
    if thread_id is not None and not belongs_to_thread(record, thread_id):
        return None
    channel = record.get("type")
    if channel not in (
        "session_meta",
        "turn_context",
        "response_item",
        "event_msg",
        "token_usage_record",
    ):
        return None
    data = record.get("payload")
    if not isinstance(data, dict):
        raise ValueError("Invalid Codex rollout payload")
    if channel == "event_msg" and data.get("type") == "item_completed":
        item = data.get("item")
        if not isinstance(item, dict):
            raise ValueError("Invalid completed Codex item")
        channel = "item_completed"
        data = {
            "started_at_ms": data.get("started_at_ms"),
            "completed_at_ms": data.get("completed_at_ms"),
            **item,
        }
    if channel in ("session_meta", "turn_context", "token_usage_record"):
        kind = channel
    else:
        kind = data.get("type")
        if not isinstance(kind, str):
            kind = None
    return RolloutItem(channel, kind, data, record.get("timestamp"))
