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

"""Codex 主会话读取覆盖多通道消息与异步工具结果。"""

import json

import pytest

from workflow_controller.driver.codex import CodexCLIDriver
from workflow_controller.driver.codex.store import OUTPUT_TEXT_LIMIT, RolloutProgressReader
from workflow_controller.driver.transcript_types import TokenUsage, TranscriptContext


def _rollout(path, *events, meta=None):
    """生成可由订阅目录或显式路径读取的原生记录。"""
    records = [("session_meta", meta or {"id": "sid", "model_provider": "provider"}), *events]
    lines = [
        json.dumps({"type": channel, "payload": item, "timestamp": f"2026-01-01T00:00:{i:02d}Z"})
        for i, (channel, item) in enumerate(records)
    ]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return TranscriptContext(driver_id="codex_cli", native_session_id="sid", source_path=path)


def test_codex_subscription_reads_messages_once_and_only_charges_step_usage(tmp_path):
    """相同通道和跨轮重发均保留，其他通道的镜像与累计用量不重复计入。"""
    sessions = tmp_path / "sessions"
    sessions.mkdir()
    user = {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "go"}]}
    counts = {
        "last_token_usage": {"input_tokens": 10, "cached_input_tokens": 4, "output_tokens": 3},
        "total_token_usage": {"input_tokens": 71, "output_tokens": 11},
    }
    _rollout(
        sessions / "rollout-sid.jsonl",
        ("turn_context", {"model": "model-x"}),
        ("event_msg", {"type": "user_message", "message": "go"}),
        ("response_item", user),
        ("response_item", user),
        ("response_item", {"type": "reasoning", "summary": [{"text": "plan"}]}),
        ("response_item", {"type": "message", "role": "assistant", "id": "a", "content": "ok"}),
        ("event_msg", {"type": "item_completed", "item": {"type": "AgentMessage", "text": "ok"}}),
        ("event_msg", {"type": "token_count", "info": counts}),
        ("event_msg", {"type": "task_complete"}),
        ("event_msg", {"type": "user_message", "message": "go"}),
        ("event_msg", {"type": "agent_message", "message": "again"}),
        ("event_msg", {"type": "token_count", "info": counts}),
        ("event_msg", {"type": "turn_aborted"}),
    )
    ctx = TranscriptContext(
        driver_id="codex_cli",
        native_session_id="sid",
        cwd="/work",
        codex_subscription_home=str(tmp_path),
    )
    first, second, thought, answer, third, last = CodexCLIDriver.read_session(ctx)
    assert first.content == second.content == third.content == "go"
    assert first.role == second.role == third.role == "user"
    assert first.time_info == {"created": 1767225602000}
    assert thought.reasoning == "plan"
    assert (answer.id, answer.model_id, answer.provider_id) == ("a", "model-x", "provider")
    assert answer.content == "ok" and answer.finish_reason == "completed"
    assert answer.usage == TokenUsage(
        input=10, output=3, total=13, cache_read=4, input_messages_tokens=10
    )
    assert last.usage is None and last.finish_reason == "cancelled"


@pytest.mark.parametrize("command_first", [True, False])
def test_codex_pairs_parallel_tools_and_prefers_full_command_result(tmp_path, command_first):
    """命令事件与协议结果不论先后都归入同一调用，完整输出和错误摘要分别保留。"""
    command = {
        "type": "CommandExecution",
        "id": "a",
        "exit_code": 2,
        "aggregated_output": "x" * 5000,
    }
    result = ("event_msg", {"type": "item_completed", "item": command})
    fallback = (
        "response_item",
        {"type": "function_call_output", "call_id": "a", "output": "fallback"},
    )
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        (
            "response_item",
            {
                "type": "function_call",
                "name": "exec_command",
                "call_id": "a",
                "arguments": '{"cmd":"ls"}',
            },
        ),
        (
            "response_item",
            {"type": "custom_tool_call", "name": "edit", "call_id": "b", "input": "中文"},
        ),
        (
            "response_item",
            {
                "type": "custom_tool_call_output",
                "call_id": "b",
                "output": {"text": "done"},
                "status": "completed",
            },
        ),
        *((result, fallback) if command_first else (fallback, result)),
        ("response_item", {"type": "function_call", "name": "read", "call_id": "c"}),
    )
    progress = RolloutProgressReader().read_messages(ctx.source_path.read_bytes().splitlines())
    edit_result, command_result = [
        message for message in progress if message["type"] == "tool_result"
    ]
    assert edit_result["tool_use_id"] == "b" and json.loads(edit_result["content"]) == {
        "text": "done"
    }
    assert command_result["tool_use_id"] == "a" and command_result["is_error"] is True
    assert command_result["content"] == "x" * OUTPUT_TEXT_LIMIT + "…[截断]"

    with ctx.source_path.open("ab") as stream:
        stream.write(b'{"type":')
    a, b, c = [row.tool_calls[0] for row in CodexCLIDriver.read_session(ctx)]
    assert a.tool_call_id == "a" and json.loads(a.args_json) == {"cmd": "ls"}
    assert a.result_json == "x" * 5000 and a.error_message == "x" * 200 and a.state == "error"
    assert a.started_ms == 1767225601000
    assert a.completed_ms == 1767225604000 + (0 if command_first else 1000)
    assert b.state == "completed" and json.loads(b.result_json) == {"text": "done"}
    assert b.args_json == "中文" and c.state == "pending"


@pytest.mark.parametrize(
    ("status", "streams", "state", "output"),
    [
        ("FAILED", {"stderr": "permission denied"}, "error", "permission denied"),
        ("COMPLETED", {"stdout": "done", "stderr": "warning"}, "completed", "done"),
        ("CANCELLED", {}, "cancelled", "fallback"),
        ("ERROR", {}, "error", "fallback"),
        ("OK", {}, "completed", "fallback"),
    ],
)
def test_codex_command_identity_status_and_empty_output(tmp_path, status, streams, state, output):
    """命令完成与协议结果共用一个调用，缺少命令输出时仍保留协议结果。"""
    path = tmp_path / "codex.jsonl"
    item = {
        "type": "CommandExecution",
        "id": "cmd",
        "call_id": "other",
        "status": status,
        "aggregated_output": "",
        **streams,
    }
    ctx = _rollout(
        path,
        ("response_item", {"type": "function_call", "call_id": "cmd", "name": "exec_command"}),
        ("response_item", {"type": "function_call_output", "call_id": "cmd", "output": "fallback"}),
        ("event_msg", {"type": "item_completed", "item": item}),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (call,) = row.tool_calls
    assert (row.role, call.tool_call_id, call.state, call.result_json) == (
        "assistant",
        "cmd",
        state,
        output,
    )
    assert call.error_message == (output if state == "error" else None)
    progress = RolloutProgressReader().read_messages(path.read_bytes().splitlines())
    assert (progress[-1]["tool_use_id"], progress[-1]["content"]) == ("cmd", output)


def test_codex_late_protocol_output_fills_failed_command(tmp_path):
    """失败事件先到且没有输出时，后到的协议结果补齐正文和错误摘要。"""
    item = {"type": "CommandExecution", "id": "a", "status": "FAILED", "aggregated_output": ""}
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "function_call", "name": "exec_command", "call_id": "a"}),
        ("event_msg", {"type": "item_completed", "item": item}),
        ("response_item", {"type": "function_call_output", "call_id": "a", "output": "denied"}),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (call,) = row.tool_calls
    assert (call.state, call.result_json, call.error_message) == ("error", "denied", "denied")
    lines = ctx.source_path.read_bytes().splitlines()
    reader = RolloutProgressReader()
    assert [m["type"] for m in reader.read_messages(lines[:-1])] == ["tool_use"]
    assert reader.read_messages(lines[-1:]) == [
        {"type": "tool_result", "tool_use_id": "a", "content": "denied", "is_error": True}
    ]


@pytest.mark.parametrize("command_first", [False, True])
@pytest.mark.parametrize("error_on_command", [False, True])
def test_codex_preserves_explicit_tool_errors(tmp_path, command_first, error_on_command):
    """没有状态的另一条记录不能清空显式错误，两种顺序都只产生一个结果。"""
    command = {"type": "CommandExecution", "id": "a", "aggregated_output": ""}
    output = {"type": "function_call_output", "call_id": "a", "output": "details"}
    source = command if error_on_command else output
    source["error"] = {"type": "Denied", "message": "not permitted"}
    events = [
        ("event_msg", {"type": "item_completed", "item": command}),
        ("response_item", output),
    ]
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "function_call", "name": "exec_command", "call_id": "a"}),
        *(events if command_first else reversed(events)),
        ("event_msg", {"type": "task_complete"}),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (call,) = row.tool_calls
    assert (call.state, call.error_type, call.error_message) == ("error", "Denied", "not permitted")
    _, result = RolloutProgressReader().read_messages(ctx.source_path.read_bytes().splitlines())
    assert result == {
        "type": "tool_result",
        "tool_use_id": "a",
        "content": "details",
        "is_error": True,
    }


def test_codex_result_before_call_keeps_name_and_arguments(tmp_path):
    """结果先到时仍能关联调用，重复的调用记录不产生额外进度。"""
    call = (
        "response_item",
        {"type": "function_call", "call_id": "a", "name": "read", "input": {"p": 1}},
    )
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "function_call_output", "call_id": "a", "output": "ok"}),
        call,
        call,
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (tool,) = row.tool_calls
    assert (row.role, tool.tool_name, tool.result_json) == ("assistant", "read", "ok")
    result, use = RolloutProgressReader().read_messages(ctx.source_path.read_bytes().splitlines())
    assert result["tool_use_id"] == use["id"] == "a"
    assert json.loads(tool.args_json) == use["input"] == {"p": 1}


def test_codex_late_protocol_error_completes_command_without_status(tmp_path):
    """命令给出正文、协议给出错误时，必须同时保留两边的信息。"""
    item = {"type": "CommandExecution", "id": "a", "aggregated_output": "details"}
    error = {
        "type": "function_call_output",
        "call_id": "a",
        "error_type": "Denied",
        "error_message": "no access",
    }
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "function_call", "name": "exec_command", "call_id": "a"}),
        ("event_msg", {"type": "item_completed", "item": item}),
        ("response_item", error),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (call,) = row.tool_calls
    assert (call.state, call.error_type, call.error_message) == ("error", "Denied", "no access")
    _, result = RolloutProgressReader().read_messages(ctx.source_path.read_bytes().splitlines())
    assert result["content"] == call.result_json == "details"
    assert result["is_error"] is True


def test_codex_shared_message_and_tool_fields(tmp_path):
    """历史保留原始 JSON，实时进度从相同记录提取正文、参数和旧版命令结果。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "reasoning", "content": "  ", "summary": [{"text": "plan"}]}),
        ("event_msg", {"type": "item_completed", "item": {"type": "AgentMessage", "text": "hi"}}),
        (
            "response_item",
            {"type": "function_call", "call_id": "a", "name": "read", "input": {"path": "a"}},
        ),
        ("response_item", {"type": "function_call_output", "call_id": "a", "output": {"value": 0}}),
        (
            "response_item",
            {"type": "custom_tool_call", "call_id": "b", "name": "edit", "input": "patch"},
        ),
        ("response_item", {"type": "custom_tool_call_output", "call_id": "b", "output": "ok"}),
        ("response_item", {"type": "function_call", "call_id": "c", "name": "exec_command"}),
        (
            "event_msg",
            {"type": "exec_command_end", "call_id": "c", "exit_code": 1, "stderr": "bad"},
        ),
    )
    thought, answer, read, edit, command = CodexCLIDriver.read_session(ctx)
    progress = RolloutProgressReader().read_messages(ctx.source_path.read_bytes().splitlines())
    thinking, text, a, result_a, b, result_b, _, result_c = progress
    assert thought.reasoning == thinking["text"] == "plan"
    assert answer.content == text["text"] == "hi"
    assert json.loads(read.tool_calls[0].args_json) == a["input"] == {"path": "a"}
    assert (
        json.loads(read.tool_calls[0].result_json)
        == json.loads(result_a["content"])
        == {"value": 0}
    )
    assert edit.tool_calls[0].args_json == b["input"]["arguments"] == "patch"
    assert edit.tool_calls[0].result_json == result_b["content"] == "ok"
    assert command.tool_calls[0].result_json == result_c["content"] == "bad"
    assert command.tool_calls[0].state == "error" and result_c["is_error"] is True


def test_codex_progress_infers_errors_while_history_uses_recorded_status(tmp_path):
    """并行工具逆序返回，进度从正文推断失败，历史只使用显式状态。"""
    path = tmp_path / "codex.jsonl"
    call = {"type": "function_call", "name": "read"}
    result = {"type": "function_call_output"}
    text = '{"error":"example"}'
    ctx = _rollout(
        path,
        ("response_item", dict(call, call_id="a")),
        ("response_item", dict(call, call_id="b")),
        ("response_item", dict(result, call_id="b", output="missing", status="failed")),
        ("response_item", dict(result, call_id="a", output=text)),
    )
    progress = RolloutProgressReader().read_messages(path.read_bytes().splitlines())
    assert [(m["tool_use_id"], m["is_error"]) for m in progress if m["type"] == "tool_result"] == [
        ("b", True),
        ("a", True),
    ]
    first, second = [row.tool_calls[0] for row in CodexCLIDriver.read_session(ctx)]
    assert (first.tool_call_id, first.result_json, first.state) == ("a", text, "unknown")
    assert (second.tool_call_id, second.result_json, second.state) == ("b", "missing", "error")


def test_codex_rejects_unrelated_and_corrupt_rollouts_but_accepts_empty_session(tmp_path):
    """显式路径仍需验证主线程和会话 ID，坏行与空历史有不同结果。"""
    path = tmp_path / "codex.jsonl"
    for meta in ({"id": "other"}, {"id": "sid", "thread_source": {"subagent": {}}}):
        with pytest.raises(ValueError, match="metadata"):
            CodexCLIDriver.read_session(_rollout(path, meta=meta))
    ctx = _rollout(path)
    assert CodexCLIDriver.read_session(ctx) == []
    with path.open("ab") as stream:
        stream.write(b"{bad}\n")
    with pytest.raises(ValueError, match="line 2"):
        CodexCLIDriver.read_session(ctx)


@pytest.mark.parametrize("outer", [{}, {"thread_id": "other"}, {"session_id": "other"}])
def test_codex_rejects_session_switch_before_unmarked_messages(tmp_path, outer):
    """切换会话的元数据必须校验，不能被普通记录的线程过滤跳过。"""
    path = tmp_path / "codex.jsonl"
    ctx = _rollout(path)
    meta = {"type": "session_meta", "payload": {"id": "other", "thread_id": "other"}, **outer}
    with path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(meta) + "\n")
        stream.write(
            '{"type":"response_item","payload":{"type":"message","content":"unrelated"}}\n'
        )
    with pytest.raises(ValueError, match="session ID mismatch"):
        CodexCLIDriver.read_session(ctx)


def test_codex_foreign_rows_do_not_consume_ordinals_or_complete_calls(tmp_path):
    """外部线程不得覆盖本会话的序号和工具结果，无状态的普通文本保留为未知。"""
    path = tmp_path / "codex.jsonl"
    ctx = _rollout(
        path, ("response_item", {"type": "function_call", "name": "read", "call_id": "a"})
    )
    with path.open("a", encoding="utf-8") as stream:
        for thread, ordinal, call_id, output in [
            ("other", 1, "a", "foreign result"),
            ("sid", 1, "a", "read result"),
            ("sid", 1, "duplicate", "duplicate"),
            ("sid", 2, "orphan", "raw"),
        ]:
            data = {
                "type": "function_call_output",
                "thread_id": thread,
                "call_id": call_id,
                "output": output,
            }
            if output == "read result":
                data["error"] = {"type": "Missing", "message": "not found"}
            stream.write(
                json.dumps({"type": "response_item", "ordinal": ordinal, "payload": data}) + "\n"
            )
    linked, orphan = [row.tool_calls[0] for row in CodexCLIDriver.read_session(ctx)]
    assert (linked.state, linked.error_type, linked.error_message) == (
        "error",
        "Missing",
        "not found",
    )
    assert orphan.result_json == "raw" and orphan.state == "unknown"


def test_codex_completed_item_and_standalone_usage(tmp_path):
    """新版 rollout 的起止时间来自 item 外层，用量记录和消息镜像不能重复。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        (
            "event_msg",
            {
                "type": "item_completed",
                "started_at_ms": 1000,
                "completed_at_ms": 1012,
                "item": {"type": "AgentMessage", "content": [{"text": "answer"}]},
            },
        ),
        ("response_item", {"type": "message", "role": "assistant", "content": "answer"}),
        (
            "token_usage_record",
            {
                "thread_id": "sid",
                "usage": {"input_tokens": 3, "output_tokens": 2},
                "thread_token_usage": {"total_tokens": 55},
            },
        ),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    assert row.content == "answer" and row.latency == 12
    assert row.time_info == {"created": 1000, "completed": 1012}
    assert row.usage and row.usage.total == 5


def test_codex_distinct_assistant_ids_keep_separate_usage(tmp_path):
    """同文的不同助手消息各自保留用量，后到的第一条镜像仍按 ID 匹配。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "message", "id": "a", "content": "same"}),
        ("token_usage_record", {"usage": {"total_tokens": 4}}),
        (
            "event_msg",
            {"type": "item_completed", "item": {"type": "AgentMessage", "id": "b", "text": "same"}},
        ),
        ("token_usage_record", {"usage": {"total_tokens": 7}}),
        (
            "event_msg",
            {"type": "item_completed", "item": {"type": "AgentMessage", "id": "a", "text": "same"}},
        ),
    )
    first, second = CodexCLIDriver.read_session(ctx)
    assert (first.id, first.usage.total) == ("a", 4)
    assert (second.id, second.usage.total) == ("b", 7)


def test_codex_late_mirror_supplies_timing_and_id(tmp_path):
    """按出现次序配对无 ID 的同文消息，补全各自的原生时间与 ID。"""
    message = ("response_item", {"type": "message", "content": "answer"})
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        message,
        message,
        *(
            (
                "event_msg",
                {
                    "type": "item_completed",
                    "started_at_ms": start,
                    "completed_at_ms": start + 12,
                    "item": {"type": "AgentMessage", "id": item_id, "text": "answer"},
                },
            )
            for item_id, start in [("a", 1000), ("b", 2000)]
        ),
    )
    first, second = CodexCLIDriver.read_session(ctx)
    assert (first.id, first.latency) == ("a", 12)
    assert (second.id, second.latency) == ("b", 12)
    assert first.time_info == {"created": 1000, "completed": 1012}
    assert second.time_info == {"created": 2000, "completed": 2012}


def test_codex_user_channels_use_different_native_ids(tmp_path):
    """用户输入和完成事件各自分配 ID，同一次输入只保留一条。"""
    message = {"type": "message", "role": "user", "id": "msg-1", "content": "go"}
    item = {"type": "UserMessage", "id": "user-2", "text": "go"}
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", message),
        ("event_msg", {"type": "item_completed", "item": item}),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    assert (row.role, row.id, row.content) == ("user", "msg-1", "go")


def _turn_item(kind, item_id, **fields):
    """构造含原生 TurnItem 的完成事件。"""
    item = {"type": kind, "id": item_id, **fields}
    return "event_msg", {
        "type": "item_completed",
        "thread_id": "sid",
        "turn_id": "t",
        "item": item,
        "started_at_ms": 1000,
        "completed_at_ms": 1012,
    }


def test_codex_unlinked_outputs_keep_their_positions(tmp_path):
    """未标调用 ID 的结果分别保留，后面的消息仍可读取。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        ("response_item", {"type": "function_call_output", "name": "read", "output": "a"}),
        ("response_item", {"type": "function_call_output", "output": "b"}),
        _turn_item("AgentMessage", "answer", content=[{"type": "Text", "text": "done"}]),
    )
    first, second, answer = CodexCLIDriver.read_session(ctx)
    assert first.role == second.role == "tool"
    for row, output in ((first, "a"), (second, "b")):
        (call,) = row.tool_calls
        assert not call.tool_call_id and call.result_json == output
    assert answer.content == "done"


def test_codex_native_reasoning_and_plan_without_protocol_mirrors(tmp_path):
    """推理摘要、原始文本和计划在没有 response_item 时也应可读。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        _turn_item("Reasoning", "r1", summary_text=["summary"]),
        _turn_item("Reasoning", "r2", summary_text=[], raw_content=["raw"]),
        _turn_item("Plan", "p", text="plan"),
    )
    summary, raw, plan = CodexCLIDriver.read_session(ctx)
    assert (summary.reasoning, raw.reasoning, plan.content) == ("summary", "raw", "plan")


def test_codex_native_tools_without_protocol_mirrors(tmp_path):
    """原生工具独立提供调用参数、执行状态和返回值。"""
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        _turn_item(
            "CommandExecution",
            "c",
            command=["echo", "hello"],
            cwd="file:///tmp",
            parsed_cmd=[],
            source="agent",
            status="completed",
            aggregated_output="hello",
        ),
        _turn_item(
            "McpToolCall",
            "m",
            server="files",
            tool="read",
            arguments={"p": "a"},
            status="failed",
            error={"message": "denied"},
        ),
        _turn_item(
            "DynamicToolCall",
            "d",
            tool="lookup",
            arguments={"key": "q"},
            status="completed",
            success=True,
            content_items=[{"type": "inputText", "text": "found"}],
        ),
        _turn_item(
            "CollabAgentToolCall",
            "a",
            tool="spawn_agent",
            status="completed",
            sender_thread_id="sid",
            receiver_thread_ids=["child"],
            prompt="check",
        ),
        _turn_item("WebSearch", "w", query="query", action={"type": "search", "query": "query"}),
        _turn_item("ImageView", "i", path="file:///tmp/pic.png"),
    )
    calls = [call for row in CodexCLIDriver.read_session(ctx) for call in row.tool_calls or []]
    assert [call.tool_call_id for call in calls] == ["c", "m", "d", "a", "w", "i"]
    command, mcp, dynamic, collab, search, image = calls
    assert (command.tool_name, command.result_json) == ("exec_command", "hello")
    assert json.loads(command.args_json)["command"] == ["echo", "hello"]
    assert "read" in mcp.tool_name and "files" in (mcp.tool_name + mcp.args_json)
    assert (mcp.state, mcp.error_message) == ("error", "denied")
    assert dynamic.tool_name == "lookup" and "found" in dynamic.result_json
    assert collab.tool_name == "spawn_agent" and "check" in collab.args_json
    assert json.loads(search.args_json)["query"] == "query"
    assert json.loads(image.args_json)["path"] == "file:///tmp/pic.png"


@pytest.mark.parametrize("command_first", [False, True])
def test_codex_command_mirror_keeps_protocol_arguments(tmp_path, command_first):
    """原生命令快照与协议调用按 ID 合并，协议参数和显式失败原因均保留。"""
    command = _turn_item(
        "CommandExecution",
        "c",
        command=["sh", "-c", "ls"],
        cwd="file:///tmp",
        parsed_cmd=[],
        source="agent",
        status="failed",
        exit_code=1,
        aggregated_output="denied",
    )
    args = {"cmd": "ls", "yield_time_ms": 500}
    call = (
        "response_item",
        {
            "type": "function_call",
            "call_id": "c",
            "name": "exec_command",
            "arguments": json.dumps(args),
        },
    )
    result = (
        "response_item",
        {"type": "function_call_output", "call_id": "c", "output": "fallback"},
    )
    ctx = _rollout(
        tmp_path / "codex.jsonl",
        *((command, call, result) if command_first else (call, result, command)),
    )
    (row,) = CodexCLIDriver.read_session(ctx)
    (tool,) = row.tool_calls
    assert row.role == "assistant" and json.loads(tool.args_json) == args
    assert (tool.state, tool.result_json, tool.error_message) == ("error", "denied", "denied")
