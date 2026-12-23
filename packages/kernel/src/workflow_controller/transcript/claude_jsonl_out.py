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

"""只为原有两个公开写出函数保留旧的按类型聚合格式。Run 导出经驱动持久化。"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from .opencode_store import (
    connect_readonly,
    parse_part,
    session_row,
    tables,
    v1_messages,
    v2_messages,
)
from .sources import is_safe_session_id

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

logger = logging.getLogger(__name__)
LEGACY_ENVELOPE = "x_context_bay"


def _iso(ms: int) -> str:
    """旧格式时间一律为 UTC。"""
    return datetime.fromtimestamp(ms / 1000, UTC).isoformat()


def _tool(part: dict, v2: bool) -> tuple[dict, dict, dict | None]:
    """旧入口按版本保留参数优先级、元数据合并及结果字符串格式。"""
    state = part.get("state", {})
    meta = state.get("metadata") or {}
    cid = part.get("callID", "")
    name = part.get("tool", "")
    if v2:
        cid = part.get("id") or cid
        name = part.get("name") or name
    direct = None if v2 else part.get("input")
    args = direct or {}
    if not direct and (state.get("input") or (v2 and state.get("input") is not None)):
        args = dict(state["input"])
        if meta.get("sessionId"):
            args["subagent_session_id"] = meta["sessionId"]
        model = meta.get("model")
        if v2 and isinstance(model, dict):
            provider, mid = model.get("providerID"), model.get("modelID")
            args["subagent_model"] = f"{provider}/{mid}" if provider and mid else mid
        elif model:
            args["subagent_model"] = model
        if title := (meta if v2 else state).get("title"):
            args["summary"] = title
    use = {"type": "tool_use", "id": cid, "name": name, "input": args}
    call = {"toolUseId": cid, "state": state.get("status", "unknown")}
    clock = (part if v2 else state).get("time")
    if isinstance(clock, dict) and clock.get("created") is not None:
        call["startedAt"] = _iso(clock["created"])
    if v2:
        value = state.get("content")
        if isinstance(value, list):
            value = (
                "\n".join(
                    b["text"]
                    for b in value
                    if isinstance(b, dict) and b.get("type") == "text" and b.get("text")
                )
                or None
            )
    else:
        value = part.get("output") or state.get("output") or None
        if value is not None and not isinstance(value, str):
            value = json.dumps(value)
    result = None
    if isinstance(value, str):
        result = {
            "type": "tool_result",
            "tool_use_id": cid,
            "content": value,
            "is_error": call["state"] not in ("completed", "ok"),
        }
    return use, call, result


def _lines(row: sqlite3.Row, data: dict, role: str, blocks: list, *, v2: bool) -> Iterator[dict]:
    """直接编码旧 JSONL，不再往返中间消息、参数和结果对象。"""
    created = int(row["time_created"])
    at = _iso(created)
    thoughts = "\n".join(
        b["text"] for b in blocks if b.get("type") == "reasoning" and b.get("text")
    )
    text = "\n".join(b["text"] for b in blocks if b.get("type") == "text" and b.get("text"))
    direct = data.get("text") if v2 else data.get("content")
    if isinstance(direct, str) and not (v2 and role == "assistant"):
        text = direct
        prefix = f"<thinking>{thoughts}</thinking>"
        if role == "assistant" and thoughts and text.startswith(prefix):
            text = text.removeprefix(prefix).lstrip("\n\x14")
    elif thoughts:
        if role == "assistant":
            text = text.lstrip("\n\x14")
        else:
            text = f"<thinking>{thoughts}</thinking>" + ("\x14" + text if text else "")
    if role != "assistant":
        if text and role in ("user", "system"):
            yield {"type": role, "message": {"role": role, "content": text}, "timestamp": at}
        return
    content = []
    if thoughts:
        content.append({"type": "thinking", "thinking": thoughts})
    if text:
        content.append({"type": "text", "text": text})
    calls, results = [], []
    for part in blocks:
        if part.get("type") == "tool":
            use, call, result = _tool(part, v2)
            content.append(use)
            calls.append(call)
            if result:
                results.append(result)
    provider = None if v2 else data.get("providerID")
    model = None if v2 else data.get("modelID")
    nested = data.get("model")
    if not model and isinstance(nested, dict):
        provider = nested.get("providerID")
        a, b = ("id", "modelID") if v2 else ("modelID", "id")
        model = nested.get(a) or nested.get(b)
    tokens = data.get("tokens") or {}
    clock = data.get("time") or {}
    if not isinstance(tokens, dict) or not isinstance(clock, dict):
        return
    cache = tokens.get("cache")
    if not isinstance(cache, dict):
        cache = {}
    usage = {
        "input_tokens": tokens.get("input", 0),
        "output_tokens": tokens.get("output", 0),
        "cache_read_input_tokens": cache.get("read") or None,
        "cache_creation_input_tokens": cache.get("write") or None,
    }
    message = {
        "id": row["id"],
        "role": role,
        "content": content or None,
        "model": f"{provider}/{model}" if provider and model else model,
        "usage": usage if tokens else None,
    }
    line: dict = {"type": role, "message": message, "timestamp": at}
    turn: dict = {}
    start, end = clock.get("created", created), clock.get("completed")
    if start and end:
        line["duration_ms"] = turn["latencyMs"] = int(end - start)
    if data.get("finish") is not None:
        line["stopReason"] = turn["stopReason"] = data["finish"]
    if tokens.get("reasoning"):
        turn["reasoningTokens"] = tokens["reasoning"]
    if model:
        turn["modelId"] = model
    if provider:
        turn["providerId"] = provider
    if calls:
        turn["toolCalls"] = calls
    turn["turnKind"] = "normal"
    line[LEGACY_ENVELOPE] = {"schema": "cc-db-turn", "version": 1, "data": turn}
    yield line
    if results:
        yield {"type": "user", "message": {"role": "user", "content": results}, "timestamp": at}


def _body(db: sqlite3.Connection, sid: str, v2: bool) -> str | None:
    """共享只读查询，保留旧入口空会话的返回值。"""
    rows = []
    if v2:
        for row in v2_messages(db, sid):
            role = row["type"]
            data = parse_part(row["data"])
            if not isinstance(data, dict) or role not in ("user", "assistant", "system"):
                continue
            blocks = (data.get("content") or []) if role == "assistant" else []
            rows.append(_lines(row, data, role, blocks, v2=True))
    else:
        for row, parts in v1_messages(db, sid):
            data = parse_part(row["data"]) or {}
            blocks = [json.loads(part["data"]) for part in parts]
            rows.append(_lines(row, data, data.get("role", "unknown"), blocks, v2=False))
    if not rows:
        return None
    return "".join(json.dumps(line, ensure_ascii=False) + "\n" for lines in rows for line in lines)


def write_opencode_session(db_path: Path, session_id: str, out_path: Path) -> bool:
    """保持旧的单件写出与缺失返回约定。"""
    try:
        with closing(connect_readonly(db_path)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            found = session_row(db, session_id)
            body = _body(db, session_id, found[0]) if found else None
    except (sqlite3.Error, AttributeError, TypeError, ValueError, OverflowError, OSError):
        return False
    if body is None:
        return False
    out_path.write_text(body, encoding="utf-8")
    return True


def write_opencode_subagents(db_path: Path, session_id: str, session_dir: Path) -> int:
    """仅旧公开接口保留 v1 已清除父行时按精确 parent_id 恢复的行为。"""
    count = 0
    if not session_id:
        return count
    try:
        with closing(connect_readonly(db_path)) as db:
            db.row_factory = sqlite3.Row
            db.execute("BEGIN")
            found = session_row(db, session_id)
            if not found and "session" not in tables(db):
                return 0
            v2 = bool(found and found[0])
            table = "session_v2" if v2 else "session"
            folder = session_dir / "subagents"
            for sid, title in db.execute(
                f"SELECT id,title FROM {table} WHERE parent_id=?", (session_id,)
            ):
                try:
                    if not is_safe_session_id(sid):
                        continue
                    body = _body(db, sid, v2)
                    if body is None:
                        continue
                    match = re.match(r"@\((\w+)\)\s+subagent", title or "") or re.match(
                        r"@(\w+)", title or ""
                    )
                    attrs = {
                        "toolUseId": None,
                        "name": match[1] if match else title or sid,
                        "agentType": None,
                    }
                    box = {
                        "schema": "cc-subagent-meta",
                        "version": 1,
                        "data": {**attrs, "subagentSessionId": sid},
                    }
                    folder.mkdir(parents=True, exist_ok=True)
                    (folder / f"{sid}.jsonl").write_text(body, encoding="utf-8")
                    meta = json.dumps({**attrs, LEGACY_ENVELOPE: box}, ensure_ascii=False, indent=2)
                    (folder / f"{sid}.meta.json").write_text(meta + "\n", encoding="utf-8")
                    count += 1
                except (
                    sqlite3.Error,
                    AttributeError,
                    TypeError,
                    ValueError,
                    OverflowError,
                    OSError,
                ) as exc:
                    logger.warning("Cannot export subagent %s: %s", sid, exc)
    except (sqlite3.Error, OSError) as exc:
        logger.warning("Cannot export children of %s: %s", session_id, exc)
    return count
