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

"""按会话选择 OpenCode v2 或 v1，用同一只读事务读取元信息和正文。"""

from __future__ import annotations

import json
import os
import re
import sqlite3
from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.session_unit import Child, envelope, legacy_file, reading_source
from workflow_controller.driver.transcript import (
    ImportData,
    ImportedTask,
    Message,
    StepFinish,
    TranscriptReader,
    absolute_path,
    content_blocks,
    input_tokens,
    is_message_role,
    object_field,
    result_text,
    same_directory,
    timestamp,
    token_count,
    tool_use,
    validate_native_id,
)
from workflow_controller.transcript.opencode_store import (
    connect_readonly,
    opencode_db_path,
    parse_part,
    session_row,
    tables,
    v1_messages,
    v2_messages,
)
from workflow_controller.transcript.types import TokenUsage

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator
    from datetime import datetime

    from workflow_controller.driver.session_unit import SessionUnit
    from workflow_controller.driver.transcript import Role
    from workflow_controller.session.session import Session


def _env_path(env: dict[str, str], *, allow_home: bool = False) -> Path:
    """只有启动和首次导入可以使用收到的 HOME。"""
    if db := env.get("OPENCODE_DB_PATH") or env.get("OPENCODE_DB"):
        return absolute_path(db)
    if not allow_home and not env.get("XDG_DATA_HOME"):
        raise ValueError("Missing OpenCode data directory")
    path = absolute_path(str(opencode_db_path(env)))
    if env.get("XDG_DATA_HOME") and (path.parent.is_symlink() or path.parent.parent.is_symlink()):
        raise ValueError("Unsafe OpenCode data directory")
    return path


@contextmanager
def _connect(path: Path) -> Iterator[sqlite3.Connection]:
    """使用转义后的文件 URI，避免文件名中的 ? 或 # 改变所读的库。"""
    if not path.is_file() or path.is_symlink():
        raise ValueError("OpenCode DB not found or unsafe")
    before = path.stat()
    with closing(connect_readonly(path)) as db:
        if path.is_symlink() or not os.path.samestat(before, path.stat()):
            raise ValueError("OpenCode database changed before read")
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        try:
            yield db
            with reading_source():
                if path.is_symlink() or not os.path.samestat(before, path.stat()):
                    raise ValueError("OpenCode database replaced during read")
        except sqlite3.OperationalError as exc:
            if str(exc).startswith(("no such table:", "no such column:")):
                raise ValueError("Invalid OpenCode schema") from exc
            raise
        except sqlite3.DatabaseError as exc:
            raise ValueError("Damaged OpenCode database") from exc


def _session(db: sqlite3.Connection, sid: str, cwd: str = "") -> tuple[bool, dict[str, Any]]:
    """显式读取找不到目标会话时不能返回空历史。"""
    found = session_row(db, sid)
    if found is None:
        raise ValueError(f"Session {sid} not found")
    v2, row = found[0], dict(found[1])
    directory = row.get("directory")
    if cwd and cwd != "." and directory and directory != "." and not same_directory(cwd, directory):
        raise ValueError("OpenCode project mismatch")
    return v2, row


def _model(value: Any) -> str:
    """从模型对象、JSON 或已有名称提取 provider/model。"""
    if isinstance(value, str):
        if not value.startswith("{"):
            return value
        try:
            value = json.loads(value)
        except ValueError:
            return value
    if isinstance(value, dict):
        model = value.get("modelID") or value.get("id")
        if model:
            return f"{value['providerID']}/{model}" if value.get("providerID") else model
    return ""


def _finish(data: dict, ts: datetime | None, turns: int = 1) -> StepFinish:
    """将原生步骤或会话更新转换成已有用量字段。"""
    tokens = object_field(data.get("tokens", {}), "tokens")
    cache = object_field(tokens.get("cache", {}), "cache")
    return StepFinish(
        {
            "input_tokens": tokens.get("input", 0),
            "output_tokens": tokens.get("output", 0),
            "cache_creation_input_tokens": cache.get("write", 0),
            "cache_read_input_tokens": cache.get("read", 0),
        },
        ts,
        data.get("cost", 0),
        (data.get("reason") or data.get("finish")) == "error",
        turns,
    )


def _tool(part: dict, importing: bool) -> list[dict[str, Any]]:
    """只按明确证据附上结果、状态和工具关联键。"""
    state = object_field(part.get("state", {}), "tool state")
    status = state.get("status")
    if status is not None and not isinstance(status, str):
        raise ValueError("Invalid tool status")
    use = tool_use(part.get("tool") or part.get("name"))
    call_id = part.get("callID") or part.get("id")
    if call_id is not None:
        use["id"] = call_id
    if "input" in state or "input" in part:
        use["input"] = state.get("input", part.get("input"))
    meta = object_field(state.get("metadata") or {}, "tool metadata")
    code = meta.get("exit")
    if not importing:
        use["state"] = "error" if type(code) is int and code else status or "unknown"
        if type(code) is int:
            use["exit_code"] = code
        if state.get("error") is not None:
            use["error"] = state["error"]
        if use["name"] in ("task", "Agent"):
            args = use.get("input")
            child = meta.get("sessionId") or (
                args.get("subagent_session_id") if isinstance(args, dict) else None
            )
            if isinstance(child, str) and child:
                use["child_session_id"] = child
        clock = object_field(state.get("time") or part.get("time") or {}, "tool time")
        for name, keys in (
            ("started_at", ("start", "created")),
            ("completed_at", ("end", "completed")),
        ):
            if (at := timestamp(clock.get(keys[0], clock.get(keys[1])))) is not None:
                use[name] = at.isoformat()
    if status in ("running", "pending"):
        return [use]
    result: dict[str, Any] = {"type": "tool_result"}
    if "id" in use:
        result["tool_use_id"] = use["id"]
    for obj, key in ((state, "output"), (state, "content"), (part, "output"), (state, "error")):
        if key in obj:
            result["content"] = obj[key]
            if obj[key] is not None:
                break
    if not importing and use["name"] in ("task", "Agent") and "child_session_id" not in use:
        match = re.search(r'<task\s+id="([^"]+)"', result_text(result.get("content")))
        if match:
            use["child_session_id"] = match[1]
    if not importing and not ("output" in state or "content" in state or "output" in part):
        return [use]
    if status in ("completed", "error") or type(code) is int:
        result["is_error"] = status == "error" or (type(code) is int and code != 0)
    elif "content" not in result:
        return [use]
    return [use, result]


def _import_tool(part: dict, use: dict, result: dict) -> ImportedTask | None:
    """只解析同一原生工具块的返回，优先使用已记录的子会话身份。"""
    if use["name"] != "task":
        return None
    output = result_text(result.get("content"))
    if "content" in result:
        result["content"] = output
    state = part.get("state", {})
    meta = object_field(state.get("metadata") or {}, "task metadata")
    child = re.search(r'<task\s+id="([^"]+)"', output)
    text = re.search(r"<task_result>\s*(.*?)\s*</task_result>", output, re.DOTALL)
    agent_id = meta.get("sessionId") or (child[1] if child else use.get("id"))
    if not agent_id:
        return None
    args = use.get("input")
    agent_type = args.get("subagent_type", "general") if isinstance(args, dict) else "general"
    return ImportedTask(agent_id, agent_type, text[1] if text else output)


def _json_object(raw: Any) -> dict[str, Any]:
    """SQLite 的 JSON 列必须是可解码的对象。"""
    return object_field(parse_part(raw), "OpenCode data")


def _parts(
    role: Role,
    parts: list[dict],
    ts: datetime | None,
    importing: bool,
) -> Iterator[Message | StepFinish | ImportedTask]:
    """保持块的来源顺序，在结算或时间变化处结束当前消息。"""
    content: list[dict[str, Any]] = []
    at = ts
    for part in content_blocks(parts):
        kind = part["type"]
        created = timestamp(object_field(part.get("time") or {}, "part time").get("created")) or ts
        if importing and content and (created != at or kind == "step-finish"):
            yield Message(role, content, at)
            content = []
        if importing:
            at = created
        if kind == "step-finish":
            if importing:
                yield _finish(part, at)
        elif kind in ("text", "reasoning"):
            if not isinstance(part.get("text"), str):
                raise ValueError("Invalid OpenCode text")
            content.append({"type": "text" if kind == "text" else "thinking", "text": part["text"]})
        elif kind == "tool":
            blocks = _tool(part, importing)
            if importing and len(blocks) == 2:
                task = _import_tool(part, blocks[0], blocks[1])
                if task:
                    yield Message(role, [*content, blocks[0]], at)
                    yield task
                    content = [blocks[1]]
                    continue
            content.extend(blocks)
    if content:
        yield Message(role, content, at)


def _native_messages(
    db: sqlite3.Connection, sid: str, v2: bool
) -> Iterator[tuple[sqlite3.Row, Role, dict, list]]:
    """共用原生消息边界。内嵌 v2 和旧版 part 都保留原序和原 ID。"""
    if v2:
        for row in v2_messages(db, sid):
            role = row["type"]
            if not is_message_role(role):
                continue
            msg = _json_object(row["data"])
            parts = msg.get("content", [])
            if isinstance(parts, str):
                parts = [{"type": "text", "text": parts}]
            if "text" in msg and not isinstance(msg["text"], str):
                raise ValueError("Invalid OpenCode message text")
            if not parts and "text" in msg:
                parts = [{"type": "text", "text": msg["text"]}]
            yield row, role, msg, parts
        return
    for row, raw in v1_messages(db, sid):
        msg = _json_object(row["data"])
        role = msg.get("role")
        if not is_message_role(role):
            raise ValueError("Invalid OpenCode role")
        parts = []
        for item in raw:
            part = _json_object(item["data"])
            if item["time_created"] is not None:
                clock = object_field(part.get("time") or {}, "part time")
                part["time"] = {"created": item["time_created"], **clock}
            parts.append(part)
        if not parts and isinstance(msg.get("content"), str):
            parts = [{"type": "text", "text": msg["content"]}]
        yield row, role, msg, parts


def _usage(msg: dict, parts: list[dict]) -> TokenUsage | None:
    """优先消息总计，仅在缺失时逐笔累加步骤，避免和消息重复。"""
    entries = (
        [msg]
        if msg.get("tokens")
        else [p for p in parts if p["type"] == "step-finish" and p.get("tokens")]
    )
    if not entries:
        return None
    usage = TokenUsage()
    for entry in entries:
        tokens = object_field(entry["tokens"], "tokens")
        cache = object_field(tokens.get("cache", {}), "cache")
        usage.input += token_count(tokens, "input")
        usage.output += token_count(tokens, "output")
        usage.reasoning += token_count(tokens, "reasoning")
        usage.cache_read += token_count(cache, "read")
        usage.cache_write += token_count(cache, "write")
        cost = entry.get("cost") or 0
        if type(cost) not in (int, float):
            raise ValueError("Invalid OpenCode cost")
        usage.cost += cost
    usage.total = usage.input + usage.output + usage.cache_read + usage.cache_write
    return usage


def _records(
    db: sqlite3.Connection, sid: str, v2: bool, meta: ImportData | None = None
) -> Iterator[Message | StepFinish | ImportedTask]:
    """导入按时间及步骤投影，读取与持久化保留原消息边界和无正文的用量。"""
    for row, role, msg, parts in _native_messages(db, sid, v2):
        raw_model = msg.get("model")
        model = raw_model if isinstance(raw_model, dict) else {}
        provider = msg.get("providerID") or model.get("providerID")
        name = msg.get("modelID") or model.get("id") or model.get("modelID")
        if isinstance(raw_model, str):
            name = raw_model
        clock = object_field(msg.get("time") or {}, "message time")
        start = timestamp(clock.get("created", row["time_created"]))
        end = timestamp(clock.get("completed"))
        if meta:
            if role == "assistant" and not meta.model:
                meta.model = _model(raw_model or {"modelID": name, "providerID": provider})
            yield from _parts(role, parts, start, True)
            if (
                v2
                and role == "assistant"
                and (msg.get("finish") or "tokens" in msg)
                and not any(p["type"] == "step-finish" for p in parts)
            ):
                yield _finish(msg, end or start)
            continue
        blocks = [
            block
            for item in _parts(role, parts, start, False)
            if isinstance(item, Message)
            for block in item.content
        ]
        if not blocks and role != "assistant":
            continue
        yield Message(
            role,
            blocks,
            start,
            id=row["id"],
            model=name,
            provider_id=provider,
            duration_ms=round((end - start).total_seconds() * 1000)
            if start and end and end >= start
            else None,
            usage=_usage(msg, parts),
            stop_reason=msg.get("finish"),
        )


def _sample_rows(
    native_id: str, parent_id: str | None, env: dict[str, str] | None, sql: str
) -> list[sqlite3.Row]:
    """实时采样与快照都只查已核对过父子关系的原生会话。"""
    try:
        with _connect(opencode_db_path(env).resolve()) as db:
            row = db.execute("SELECT parent_id FROM session WHERE id=?", (native_id,)).fetchone()
            if row is None or (parent_id is not None and row[0] != parent_id):
                return []
            return db.execute(sql, (native_id,)).fetchall()
    except (ValueError, sqlite3.Error):
        return []


class OpenCodeReader(TranscriptReader):
    """OpenCode 原生会话历史。"""

    framework = "opencode"

    def query_path(self, cwd: Path, env: dict[str, str]) -> Path:
        """按本次子进程接收的环境定位会话库。"""
        return _env_path(env, allow_home=True)

    def summary(self, session: Session) -> tuple[str, str]:
        """列表和详情只查绑定库中的一行，来源不明确时保留本地信息。"""
        try:
            native_id, path, cwd = self._binding(session, False)
            with _connect(path or _env_path(session.config.env_overrides)) as db:
                _, row = _session(db, native_id, cwd)
                title = row.get("title") or ""
                if not isinstance(title, str):
                    raise ValueError("Invalid OpenCode title")
                return "" if title.startswith("New session") else title, _model(row.get("model"))
        except (ValueError, OSError, sqlite3.Error):
            return "", ""

    def list_importable(
        self, directory: str = "", *, scan_user_homes: bool = False
    ) -> list[dict[str, Any]]:
        """列出可导入主会话，双写库按 ID 保留 v2。"""
        sessions = {}
        try:
            with _connect(_env_path(dict(os.environ), allow_home=True)) as db:
                available = tables(db)
                for table in ("session", "session_v2"):
                    if table in available:
                        for row in db.execute(f"SELECT * FROM {table}"):
                            sessions[row["id"]] = dict(row)
        except (OSError, ValueError, sqlite3.Error):
            return []
        result = []
        for sid, row in sessions.items():
            if row.get("parent_id") or (
                directory and row.get("directory") and row["directory"] != directory
            ):
                continue
            result.append(
                {
                    "id": sid,
                    "title": row.get("title") or "Untitled",
                    "created": int(row.get("time_created") or 0),
                    "updated": int(row.get("time_updated") or 0),
                    "tokens": {
                        "input": row.get("tokens_input") or 0,
                        "output": row.get("tokens_output") or 0,
                    },
                    "cost": row.get("cost") or 0.0,
                    "agent": row.get("agent") or "default",
                    "model": row.get("model") or "unknown",
                    "directory": row.get("directory") or ".",
                }
            )
        return sorted(result, key=lambda item: item["updated"], reverse=True)

    def read_import(
        self, native_id: str, directory: str = "", *, scan_user_homes: bool = False
    ) -> tuple[Path, ImportData]:
        """只在导入时收集元信息、步骤和最后一次会话结算。"""
        validate_native_id(native_id)
        path = _env_path(dict(os.environ), allow_home=True)
        with _connect(path) as db:
            v2, row = _session(db, native_id, directory)
            meta = ImportData(
                title=row.get("title") or "",
                cwd=row.get("directory") or ".",
                model=_model(row.get("model")),
                created=timestamp(row.get("time_created")),
                emit_init=True,
            )
            for record in _records(db, native_id, v2, meta):
                if not meta.created and not isinstance(record, ImportedTask):
                    meta.created = record.timestamp
                meta.records.append(record)
            if "event" in tables(db):
                update = db.execute(
                    """
                    SELECT data FROM event WHERE aggregate_id=? AND type='session.updated.1'
                    ORDER BY CAST(seq AS INTEGER) DESC LIMIT 1
                    """,
                    (native_id,),
                ).fetchone()
                if update:
                    data = _json_object(update[0])
                    info = object_field(data.get("info", data.get("data")), "session update")
                    turns = sum(
                        block["type"] in ("text", "thinking")
                        for record in meta.records
                        if isinstance(record, Message) and record.role == "assistant"
                        for block in record.content
                    )
                    updated = timestamp(row.get("time_updated"))
                    meta.created = meta.created or updated
                    meta.records.append(_finish(info, updated, turns))
        return path.resolve(), meta

    def read_context(
        self,
        cwd: str,
        native_id: str,
        env: dict[str, str] | None,
        *,
        parent_id: str | None = None,
    ) -> int:
        """沿用原生父子检查和已结算消息的限量查询。"""
        rows = _sample_rows(
            native_id,
            parent_id,
            env,
            "SELECT data FROM message WHERE session_id=? ORDER BY time_created DESC LIMIT 20",
        )
        for (raw,) in rows:
            message = parse_part(raw)
            if not isinstance(message, dict) or message.get("role") != "assistant":
                continue
            time = message.get("time")
            tokens = message.get("tokens")
            if (
                not isinstance(time, dict)
                or not time.get("completed")
                or not isinstance(tokens, dict)
            ):
                continue
            cache = tokens.get("cache")
            if not isinstance(cache, dict):
                cache = {}
            count = input_tokens(tokens.get("input"), cache.get("write"), cache.get("read"))
            if count:
                return count
        return 0

    def snapshot(
        self,
        cwd: str,
        native_id: str,
        target: Path,
        env: dict[str, str] | None,
        *,
        parent_id: str | None = None,
    ) -> bool:
        """按原来的消息和 part 格式保存快照。"""
        rows = _sample_rows(
            native_id,
            parent_id,
            env,
            "SELECT 'message', data, time_created FROM message WHERE session_id=?1 "
            "UNION ALL SELECT 'part', data, time_created FROM part WHERE session_id=?1 "
            "ORDER BY time_created",
        )
        if not rows:
            return False
        try:
            with target.open("w", encoding="utf-8") as out:
                for kind, raw, _ in rows:
                    item = {"kind": kind, "data": json.loads(raw)}
                    out.write(json.dumps(item, ensure_ascii=False) + "\n")
        except (TypeError, json.JSONDecodeError):
            return False
        return True

    def _load(
        self, session: Session, native_id: str, path: Path | None, cwd: str
    ) -> Generator[Message]:
        """只向普通读取方交付正文。"""
        with _connect(path or _env_path(session.config.env_overrides)) as db:
            v2, row = _session(db, native_id, cwd)
            for record in _records(db, native_id, v2):
                if isinstance(record, Message):
                    yield replace(record, parent_session_id=row.get("parent_id"))

    def _persist(self, session: Session, unit: SessionUnit, path: Path | None, cwd: str) -> None:
        """保存原生会话及有明确血缘的子件。"""
        env = session.config.env_overrides
        legacy = path is None and not any(
            k in env for k in ("OPENCODE_DB_PATH", "OPENCODE_DB", "XDG_DATA_HOME")
        )
        with ExitStack() as stack:
            with reading_source():
                if legacy:
                    path = legacy_file(cwd, env, Path(".local/share/opencode/opencode.db"))
                db = stack.enter_context(_connect(path or _env_path(env)))
                v2, main = _session(db, unit.sid, cwd)
                if legacy and not same_directory(main.get("directory"), cwd):
                    raise ValueError("Unconfirmed OpenCode project")
            table = "session_v2" if v2 else "session"
            has_parent = "parent_id" in main

            def write(sid: str, parent: str | None, target: Path) -> list[Child]:
                """同一事务、同一表、直接父 ID，再结合真实的工具关联。"""
                if parent:
                    row = (
                        db.execute(
                            f"SELECT * FROM {table} WHERE id=? AND parent_id=?", (sid, parent)
                        ).fetchone()
                        if has_parent
                        else None
                    )
                    if not row:
                        raise ValueError("Missing OpenCode child or wrong parent")
                    directory = dict(row).get("directory")
                    if (
                        directory
                        and directory != "."
                        and cwd != "."
                        and not same_directory(directory, cwd)
                    ):
                        raise ValueError("OpenCode child project mismatch")
                children = {}
                if has_parent:
                    for child in db.execute(
                        f"SELECT * FROM {table} WHERE parent_id=? ORDER BY id", (sid,)
                    ):
                        fields = dict(child)
                        key = fields["id"]
                        if not isinstance(key, str):
                            unit.missing.append(sid)
                            continue
                        title = fields.get("title") or ""
                        match = re.match(r"@\(?(\w+)\)?", title)
                        children[key] = Child(
                            key,
                            name=match[1] if match else title or None,
                            agent_type=fields.get("agent"),
                        )
                with target.open("x", encoding="utf-8") as stream:
                    for record in _records(db, sid, v2):
                        if isinstance(record, Message):
                            for line in _lines(record, children):
                                stream.write(json.dumps(line, ensure_ascii=False) + "\n")
                    if not stream.tell():
                        raise ValueError("Empty OpenCode session")
                return list(children.values())

            unit.write_tree(write)


def _lines(message: Message, children: dict[str, Child]) -> Iterator[dict]:
    """保留同一 assistant 的块序和结算，只有存在的工具结果才单独写出。"""
    blocks = []
    calls = []
    results = []
    for block in message.content:
        kind = block["type"]
        if kind == "thinking":
            blocks.append({"type": "thinking", "thinking": block["text"]})
        elif kind == "tool_use":
            use: dict[str, Any] = {
                k: block[k] for k in ("type", "name", "id", "input") if k in block
            }
            call = {"toolUseId": use.get("id"), "state": block["state"]}
            for key, field in (
                ("started_at", "startedAt"),
                ("completed_at", "completedAt"),
                ("exit_code", "exitCode"),
                ("error", "errorMessage"),
            ):
                if key in block:
                    call[field] = block[key]
            if "startedAt" in call and "completedAt" in call:
                start = timestamp(call["startedAt"])
                end = timestamp(call["completedAt"])
                if start and end and end >= start:
                    call["durationMs"] = round((end - start).total_seconds() * 1000)
            calls.append(call)
            if child := block.get("child_session_id"):
                previous = children.get(child, Child(child))
                args = use.get("input")
                if args is None:
                    args = {}
                if isinstance(args, dict):
                    use["input"] = {**args, "subagent_session_id": child}
                children[child] = Child(
                    child,
                    previous.tool_id or use.get("id"),
                    previous.name,
                    previous.agent_type
                    or (args.get("subagent_type") if isinstance(args, dict) else None),
                )
            blocks.append(use)
        elif kind == "tool_result" and message.role == "assistant":
            if block.get("content") is not None:
                results.append({**block, "content": result_text(block["content"])})
        else:
            blocks.append(block)
    payload: dict = {"role": message.role, "id": message.id, "content": blocks or None}
    at = message.timestamp.isoformat() if message.timestamp else None
    line: dict = {"type": message.role, "message": payload, "timestamp": at}
    if message.role == "assistant":
        turn: dict = {"turnKind": "normal"}
        if message.model:
            turn["modelId"] = message.model
            payload["model"] = (
                f"{message.provider_id}/{message.model}" if message.provider_id else message.model
            )
        if message.provider_id:
            turn["providerId"] = message.provider_id
        if message.duration_ms is not None:
            line["duration_ms"] = turn["latencyMs"] = message.duration_ms
        if message.stop_reason:
            line["stopReason"] = turn["stopReason"] = message.stop_reason
        if usage := message.usage:
            payload["usage"] = {
                "input_tokens": usage.input,
                "output_tokens": usage.output,
                "cache_read_input_tokens": usage.cache_read,
                "cache_creation_input_tokens": usage.cache_write,
            }
            turn["reasoningTokens"] = usage.reasoning
        if calls:
            turn["toolCalls"] = calls
        line.update(envelope("cc-db-turn", turn))
    elif len(blocks) == 1 and blocks[0]["type"] == "text":
        payload["content"] = blocks[0]["text"]
    yield line
    if results:
        yield {"type": "user", "message": {"role": "user", "content": results}, "timestamp": at}
