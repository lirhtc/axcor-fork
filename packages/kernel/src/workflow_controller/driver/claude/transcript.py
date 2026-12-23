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

"""Claude CLI 和 SDK 的原生项目日志。"""

from __future__ import annotations

import json
import os
import re
import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.session_unit import Child, copy_log, legacy_file, reading_source
from workflow_controller.driver.transcript import (
    ImportData,
    Message,
    StepFinish,
    TranscriptReader,
    absolute_path,
    checked_file,
    content_blocks,
    input_tokens,
    is_message_role,
    jsonl_rows,
    native_stream,
    object_field,
    result_text,
    same_directory,
    timestamp,
    token_count,
    tool_result,
    tool_use,
    validate_native_id,
)
from workflow_controller.transcript.sources import claude_config_dirs, claude_project_key
from workflow_controller.transcript.types import TokenUsage

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

    from workflow_controller.driver.session_unit import SessionUnit
    from workflow_controller.session.session import Session


def _blocks(content: Any) -> Iterator[dict[str, Any]]:
    """按块筛选字段，保留显式空值以及结构化工具输出。"""
    if isinstance(content, str):
        yield {"type": "text", "text": content}
        return
    if content is None:
        return
    for block in content_blocks(content):
        kind = block.get("type")
        if kind in ("text", "thinking"):
            text = block.get(kind, block.get("text"))
            if not isinstance(text, str):
                raise ValueError("Invalid Claude text block")
            yield {"type": kind, "text": text}
        elif kind == "tool_use":
            yield tool_use(block.get("name"), block)
        elif kind == "tool_result":
            result = tool_result(block, key="tool_use_id", output="content")
            if "is_error" in block:
                result["is_error"] = block["is_error"]
            yield result


def _records(
    path: Path, native_id: str, cwd: str, meta: ImportData | None = None
) -> Iterator[Message | StepFinish]:
    """流式解码，同时收集导入和列表需要的字段。"""
    recognized = False
    project = ""
    last_usage = None
    for row in jsonl_rows(path):
        if any(row.get(k) not in (None, native_id) for k in ("sessionId", "session_id")):
            raise ValueError("Claude session ID mismatch")
        if row.get("isSidechain"):
            raise ValueError("Claude sidechain cannot be a main session")
        if row.get("cwd") and not project:
            project = str(absolute_path(row["cwd"]))
            if cwd and not same_directory(project, cwd):
                raise ValueError("Claude project mismatch")
            if meta:
                meta.cwd = project
        ts = timestamp(row.get("timestamp"))
        if meta and not meta.created:
            meta.created = ts
        role = row.get("type")
        if not is_message_role(role):
            continue
        recognized = True
        message = row.get("message", row if role == "system" else None)
        if not isinstance(message, dict) or message.get("role", role) != role:
            raise ValueError("Invalid Claude message")
        if meta and role == "assistant":
            meta.model = meta.model or message.get("model") or ""
            if isinstance(message.get("usage"), dict) and message["usage"]:
                last_usage = message["usage"], ts
        content = list(_blocks(message.get("content", [])))
        usage = None
        if not meta and role == "assistant" and message.get("usage"):
            counts = object_field(message["usage"], "Claude usage")
            incoming = token_count(counts, "input_tokens")
            output = token_count(counts, "output_tokens")
            read = token_count(counts, "cache_read_input_tokens")
            write = token_count(counts, "cache_creation_input_tokens")
            usage = TokenUsage(
                incoming + output + read + write,
                incoming,
                output,
                cache_read=read,
                cache_write=write,
            )
        if not content and not (
            role == "assistant" and (usage or message.get("stop_reason")) and not meta
        ):
            continue
        if meta and role == "user" and not meta.title:
            meta.title = "".join(b["text"] for b in content if b["type"] == "text").strip()
        yield Message(
            role,
            content,
            ts,
            id=message.get("id") or row.get("uuid"),
            model=message.get("model"),
            usage=usage,
            stop_reason=message.get("stop_reason") or row.get("stopReason"),
            duration_ms=row.get("duration_ms"),
        )
    if not recognized:
        raise ValueError("No Claude messages in transcript")
    if last_usage:
        yield StepFinish(*last_usage)


def _config_dir(cwd: Path, env: dict[str, str]) -> Path:
    """仅在执行和实时采样时解析配置目录，历史读取只使用已确认的路径。"""
    if root := env.get("CLAUDE_CONFIG_DIR"):
        return cwd / Path(root).expanduser()
    return absolute_path(env.get("HOME") or str(Path.home())) / ".claude"


def _context_file(cwd: str, relative: Path, env: dict[str, str] | None) -> Path:
    """实时采样允许 CLI 的实际工作区不同于 add-dir，同名候选必须唯一。"""
    root = _config_dir(Path(cwd).resolve(), env or dict(os.environ))
    projects = root / "projects"
    direct = projects / claude_project_key(cwd) / relative
    if direct.is_file():
        return checked_file(root, direct)
    matches = [p for p in projects.glob(f"*/{relative}") if p.is_file()]
    return checked_file(root, matches[0]) if len(matches) == 1 else direct


class ClaudeReader(TranscriptReader):
    """Claude 原生会话历史。"""

    framework = "claude-code"

    def read_import(
        self, native_id: str, directory: str = "", *, scan_user_homes: bool = False
    ) -> tuple[Path, ImportData]:
        """只接受授权项目中唯一的同名原生文件。"""
        if self.driver_id != "claude_sdk":
            return super().read_import(native_id, directory, scan_user_homes=scan_user_homes)
        if not directory:
            raise ValueError("directory is required for Claude Code import")
        validate_native_id(native_id)
        cwd = str(Path(directory).expanduser().resolve())
        paths = []
        for root in claude_config_dirs(scan_user_homes=scan_user_homes):
            path = root / "projects" / claude_project_key(cwd) / f"{native_id}.jsonl"
            try:
                if path.is_file():
                    paths.append(checked_file(root, path))
            except OSError:
                continue
        if len(paths) != 1:
            raise ValueError(f"Session {native_id} not found or ambiguous")
        path = paths[0]
        meta = ImportData()
        meta.records.extend(_records(path, native_id, cwd, meta))
        meta.cwd = meta.cwd or cwd
        meta.model = meta.model or "unknown"
        return path.parents[2].resolve(), meta

    def list_importable(
        self, directory: str = "", *, scan_user_homes: bool = False
    ) -> list[dict[str, Any]]:
        """仅读取列表需要的首条提示和模型，跨项目列表保留最近 200 条。"""
        if self.driver_id != "claude_sdk":
            return []
        files = {}
        for root in claude_config_dirs(scan_user_homes=scan_user_homes):
            pattern = f"{claude_project_key(directory) if directory else '*'}/*.jsonl"
            for path in (root / "projects").glob(pattern):
                try:
                    path = checked_file(root, path)
                    files[path] = path.stat()
                except (OSError, ValueError):
                    continue
        paths = sorted(files, key=lambda p: files[p].st_mtime, reverse=True)
        result = []
        for path in paths if directory else paths[:200]:
            meta = ImportData()
            try:
                for _ in _records(path, path.stem, directory, meta):
                    if meta.title and meta.model:
                        break
            except (OSError, ValueError):
                continue
            result.append(
                {
                    "id": path.stem,
                    "title": meta.title[:80] or "Untitled",
                    "created": int(files[path].st_ctime * 1000),
                    "updated": int(files[path].st_mtime * 1000),
                    "tokens": {"input": 0, "output": 0},
                    "cost": 0.0,
                    "agent": "claude_code",
                    "model": meta.model or "unknown",
                    "directory": meta.cwd or directory or path.parent.name.replace("-", "/"),
                }
            )
        return result

    def summarize_subagent(
        self, path: Path, *, session: Session | None = None, scan_user_homes: bool = False
    ) -> tuple[int, str]:
        """子代理摘要允许跳过写入中的坏行和未注明角色的旧记录。"""
        total = 0
        texts: list[str] = []
        try:
            if session is not None:
                native_id, root, cwd = self._binding(session, scan_user_homes)
                root = root or absolute_path(session.config.env_overrides.get("CLAUDE_CONFIG_DIR"))
                project = claude_project_key(str(absolute_path(cwd).resolve()))
                directory = root / "projects" / project / native_id / "subagents"
                path = checked_file(root, path)
                if not path.is_relative_to(directory) or not path.match("agent-*.jsonl"):
                    return 0, ""
            with path.open(encoding="utf-8") as stream:
                for line in stream:
                    try:
                        row = json.loads(line)
                        if not isinstance(row, dict):
                            continue
                        msg = row["message"] if isinstance(row.get("message"), dict) else row
                        usage = (
                            row["usage"] if isinstance(row.get("usage"), dict) else msg.get("usage")
                        )
                        if isinstance(usage, dict):
                            total += int(usage.get("output_tokens") or 0)
                        # 实时摘要只看文本，同行未写完的工具块不影响已有文字。
                        content = msg.get("content")
                        if isinstance(content, str):
                            texts.append(content)
                        elif isinstance(content, list):
                            texts.extend(
                                str(b.get("text", ""))
                                for b in content
                                if isinstance(b, dict) and b.get("type") == "text"
                            )
                    except (TypeError, ValueError):
                        continue
        except (OSError, ValueError):
            return 0, ""
        return total, "\n".join(text for text in texts if text.strip())

    @staticmethod
    def claude_main_transcript_path(
        cwd: str, session_id: str, env: dict[str, str] | None = None
    ) -> Path:
        """定位参与实时采样的主会话文件。"""
        return _context_file(cwd, Path(f"{validate_native_id(session_id)}.jsonl"), env)

    @staticmethod
    def claude_transcript_path(
        cwd: str, parent_id: str, agent_id: str, env: dict[str, str] | None = None
    ) -> Path:
        """只查指定主会话目录内的子代理。"""
        relative = (
            Path(validate_native_id(parent_id))
            / "subagents"
            / f"agent-{validate_native_id(agent_id)}.jsonl"
        )
        return _context_file(cwd, relative, env)

    @staticmethod
    def read_claude_context(path: Path) -> int:
        """Return the latest recorded assistant input, including cache tokens."""
        try:
            with path.open("rb") as transcript:
                size = transcript.seek(0, 2)
                offset = max(size - 8 * 1024 * 1024, 0)
                transcript.seek(offset)
                raw = transcript.read()
        except OSError:
            return 0
        lines = raw.decode("utf-8", errors="replace").splitlines()
        if offset:
            lines = lines[1:]
        for line in reversed(lines):
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(row, dict) or row.get("type") != "assistant":
                continue
            message = row.get("message") or {}
            if not isinstance(message, dict) or not isinstance(message.get("usage"), dict):
                continue
            usage = message["usage"]
            value = input_tokens(
                usage.get("input_tokens"),
                usage.get("cache_creation_input_tokens"),
                usage.get("cache_read_input_tokens"),
            )
            if value:
                return value
        return 0

    def query_path(self, cwd: Path, env: dict[str, str]) -> Path:
        """与 CLI / SDK 的配置目录选择一致。"""
        return _config_dir(cwd, env)

    def _context_path(
        self, cwd: str, native_id: str, parent_id: str | None, env: dict[str, str] | None
    ) -> Path:
        """主会话和子代理使用各自的原生文件布局。"""
        if parent_id is None:
            return self.claude_main_transcript_path(cwd, native_id, env)
        return self.claude_transcript_path(cwd, parent_id, native_id, env)

    def read_context(
        self,
        cwd: str,
        native_id: str,
        env: dict[str, str] | None,
        *,
        parent_id: str | None = None,
    ) -> int:
        """只采样日志尾部，允许末行尚未写完。"""
        return self.read_claude_context(self._context_path(cwd, native_id, parent_id, env))

    def snapshot(
        self,
        cwd: str,
        native_id: str,
        target: Path,
        env: dict[str, str] | None,
        *,
        parent_id: str | None = None,
    ) -> bool:
        """直接复制原始日志，不重编码消息。"""
        shutil.copyfile(self._context_path(cwd, native_id, parent_id, env), target)
        return True

    def _check_import(self, path: Path, scan_user_homes: bool) -> None:
        """撤回跨用户权限后，已导入会话也不可继续访问该目录。"""
        roots = claude_config_dirs(scan_user_homes=scan_user_homes)
        if self.driver_id != "claude_sdk" or not any(path == root.resolve() for root in roots):
            raise ValueError("Claude import directory is no longer authorized")

    def _load(
        self, session: Session, native_id: str, path: Path | None, cwd: str
    ) -> Generator[Message]:
        """只查已记录的配置根和工作目录，不跨项目搜索。"""
        cwd = str(absolute_path(cwd).resolve())
        root = path or absolute_path(session.config.env_overrides.get("CLAUDE_CONFIG_DIR"))
        path = root / "projects" / claude_project_key(cwd) / f"{native_id}.jsonl"
        records = _records(checked_file(root, path), native_id, cwd)
        return (record for record in records if isinstance(record, Message))

    def _persist(self, session: Session, unit: SessionUnit, path: Path | None, cwd: str) -> None:
        """用真实派发和子头确认直接父，兼容平铺与分层目录。"""
        env = session.config.env_overrides
        cwd = str(absolute_path(cwd).resolve())
        relative = Path("projects") / claude_project_key(cwd) / f"{unit.sid}.jsonl"
        legacy = path is None and "CLAUDE_CONFIG_DIR" not in env
        if legacy:
            main = legacy_file(cwd, env, Path(".claude") / relative)
            root = main.parents[2]
        else:
            root = path or absolute_path(env.get("CLAUDE_CONFIG_DIR"))
            main = root / relative
        directory = main.with_suffix("") / "subagents"
        files: dict[str, Path] = {unit.sid: main}
        owners: dict[str, str] = {}
        details: dict[str, dict] = {}
        blocked: set[str] = set()
        processed: set[str] = set()

        def write(sid: str, parent: str | None, target: Path) -> list[Child]:
            """每个父件只领取本层派发，平铺孙件留给已验证的直接父。"""
            source = files.get(sid, directory / f"agent-{sid}.jsonl")
            with reading_source():
                source = checked_file(root, source)
            copy_log(source, target)
            calls, links = _dispatches(target, unit.sid, sid, parent, cwd, legacy and not parent)
            processed.add(sid)
            folder = source.with_suffix("") / "subagents"
            try:
                with reading_source():
                    if folder.resolve() != root.resolve() / folder.relative_to(root.resolve()):
                        raise ValueError("Unsafe Claude subagent directory")
                    candidates = sorted(folder.glob("*.jsonl")) if folder.exists() else []
            except ValueError:
                unit.missing.append(sid)
                candidates = []
            names = {file.stem for file in candidates}
            for file in candidates:
                child = file.stem.removeprefix("agent-")
                if child in unit.members:
                    continue
                if not file.stem.startswith(("agent-", "sub-")) and (
                    child not in links or f"agent-{child}" in names
                ):
                    continue
                try:
                    validate_native_id(child)
                    if child in files and files[child] != file:
                        raise ValueError("Duplicate Claude agent")
                    with reading_source():
                        meta, owner = _agent_owner(root, file, child, sid, unit.sid)
                    files[child] = file
                    owners[child] = owner
                    details[child] = meta
                except (ValueError, RuntimeError):
                    blocked.add(child)
                    unit.missing.append(child or file.stem)
            children = []
            owned = [child for child, owner in owners.items() if owner == sid]
            for child in dict.fromkeys([*links, *owned]):
                if child in blocked:
                    continue
                meta = details.get(child, {})
                declared = meta.get("toolUseId")
                call = links.get(child) or declared
                if owners.get(child, sid) != sid or (
                    declared
                    and (
                        not isinstance(declared, str)
                        or declared not in calls
                        or calls[declared][1] not in (None, child)
                    )
                ):
                    unit.missing.append(child)
                    continue
                children.append(
                    Child(
                        child,
                        call,
                        meta.get("name"),
                        meta.get("agentType") or (calls[call][0] if call else None),
                    )
                )
            return children

        unit.write_tree(write)
        unit.missing.extend(
            child
            for child, owner in owners.items()
            if owner not in processed and owner not in unit.members
        )


def _agent_owner(
    root: Path, file: Path, child: str, folder_parent: str, root_id: str
) -> tuple[dict, str]:
    """平铺子件的显式直接父优先于目录层级，冲突时拒绝。"""
    meta_file = file.with_suffix(".meta.json")
    meta = {}
    if meta_file.exists() or meta_file.is_symlink():
        with native_stream(checked_file(root, meta_file)) as stream:
            meta = object_field(json.load(stream), "Claude agent metadata")
    with native_stream(checked_file(root, file)) as stream:
        first = object_field(json.loads(stream.readline()), "Claude agent header")
    parents = {
        validate_native_id(value)
        for row in (meta, first)
        for key in ("parentAgentId", "parentSessionId")
        if (value := row.get(key)) and (key == "parentAgentId" or value != root_id)
    }
    if (
        len(parents) > 1
        or meta.get("subagentSessionId") not in (None, child)
        or meta.get("agentId") not in (None, child)
        or first.get("agentId") not in (None, child)
    ):
        raise ValueError("Conflicting Claude agent identity")
    return meta, next(iter(parents), folder_parent)


def _dispatches(
    path: Path, root_id: str, sid: str, parent: str | None, cwd: str, require_identity: bool = False
) -> tuple[dict, dict]:
    """验证每一行的归属，关联 Task/Agent 调用与带有原生 agentId 的回执。"""
    calls: dict[str, tuple[str | None, str | None]] = {}
    identified = False
    for row in jsonl_rows(path):
        if root_id in (row.get("sessionId"), row.get("session_id")) and row.get("cwd"):
            identified = True
        if any(row.get(k) not in (None, root_id, sid) for k in ("sessionId", "session_id")):
            raise ValueError("Claude session ID mismatch")
        if parent and (
            row.get("parentSessionId") not in (None, parent, root_id)
            or row.get("agentId") not in (None, sid)
            or row.get("parentAgentId") not in (None, parent)
        ):
            raise ValueError("Claude agent mismatch")
        if not parent and row.get("isSidechain"):
            raise ValueError("Claude sidechain cannot be a main session")
        if row.get("cwd") and not same_directory(row["cwd"], cwd):
            raise ValueError("Claude workspace mismatch")
        if row.get("type") not in ("user", "assistant"):
            continue
        msg = object_field(row.get("message"), "Claude message")
        blocks = list(_blocks(msg.get("content")))
        for block in blocks:
            if block["type"] == "tool_use" and block["name"] in ("Task", "Agent"):
                cid = block.get("id")
                args = block.get("input")
                if isinstance(cid, str):
                    args = args if isinstance(args, dict) else {}
                    child = args.get("subagent_session_id") or args.get("resume")
                    calls[cid] = (
                        args.get("subagent_type"),
                        child if isinstance(child, str) else None,
                    )
        results = [
            b for b in blocks if b["type"] == "tool_result" and b.get("tool_use_id") in calls
        ]
        for block in results:
            payload = row.get("toolUseResult")
            aid = (
                payload.get("agentId") if isinstance(payload, dict) and len(results) == 1 else None
            )
            match = re.search(r"(?m)^agentId:\s*([\w.-]+)", result_text(block.get("content")))
            if not aid and match:
                aid = match[1]
            if isinstance(aid, str) and aid:
                cid = block["tool_use_id"]
                calls[cid] = (calls[cid][0], aid)
    if require_identity and not identified:
        raise ValueError("Missing legacy Claude session and project identity")
    # 按真实调用顺序选首个工具，异步回执可能逆序。
    links: dict[str, str] = {}
    for cid, (_, child) in calls.items():
        if child:
            links.setdefault(child, cid)
    return calls, links
