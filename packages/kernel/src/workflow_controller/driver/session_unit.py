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

"""由驱动在确定的来源内枚举血缘并写出 Workflow Bundle 会话单元。"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.transcript import (
    absolute_path,
    checked_file,
    native_stream,
    validate_native_id,
)
from workflow_controller.transcript.claude_jsonl_out import LEGACY_ENVELOPE

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

logger = logging.getLogger(__name__)


def envelope(schema: str, data: dict[str, Any]) -> dict[str, Any]:
    """兼容旧单元识别和 Insight 的行级扩展。"""
    box = {"schema": schema, "version": 1, "data": data}
    return {"x_lake": box, LEGACY_ENVELOPE: box}


@contextmanager
def reading_source() -> Iterator[None]:
    """仅包围来源访问，目标写入错误仍需终止整次发布。"""
    try:
        yield
    except (OSError, sqlite3.Error, RuntimeError) as exc:
        logger.warning("Transcript source unavailable (%s)", type(exc).__name__)
        raise ValueError("Unavailable transcript source") from exc


def legacy_file(cwd: str, env: dict[str, str], relative: Path) -> Path:
    """只在旧导出中核验本用户的默认位置，不依赖当前厂商配置。"""
    if os.name != "posix":
        raise ValueError("Cannot verify legacy source owner")
    import pwd

    uid = os.geteuid()
    with reading_source():
        work = absolute_path(cwd)
        if "HOME" in env:
            home = absolute_path(env["HOME"])
        else:
            home = absolute_path(os.environ.get("HOME"))
            if not work.is_relative_to(home) or work == home or work.resolve() != work:
                raise ValueError("Unconfirmed legacy project")
            try:
                account = Path(pwd.getpwuid(uid).pw_dir)
            except KeyError as exc:
                raise ValueError("Unknown legacy account") from exc
            if account != home or work.stat().st_uid != uid:
                raise ValueError("Legacy account or home changed")
        if home.resolve() != home or home.stat().st_uid != uid:
            raise ValueError("Unsafe legacy home")
        path = checked_file(home, home / relative)
        if path.stat().st_uid != uid:
            raise ValueError("Foreign legacy source")
        return path


def _chunks(source: Path) -> Iterator[bytes]:
    """只转换读取失败。writelines 的写入异常不会传入此生成器。"""
    with reading_source(), native_stream(source) as stream:
        while chunk := stream.read(256 * 1024):
            yield chunk


def copy_log(source: Path, target: Path) -> None:
    """冻结原件，在独立副本上核验身份和派发。"""
    with target.open("xb") as out:
        out.writelines(_chunks(source))


@dataclass(frozen=True)
class Child:
    """父会话中有原生证据的派发。"""

    id: str
    tool_id: str | None = None
    name: str | None = None
    agent_type: str | None = None


@dataclass
class SessionUnit:
    """每次导出单独持有待处理队列和缺失清单。"""

    root: Path
    sid: str
    framework: str
    members: frozenset[str]
    missing: list[str] = field(default_factory=list)

    def write_tree(
        self, write: Callable[[str, str | None, Path], Iterable[Child]], *, suffix: str = ""
    ) -> None:
        """平铺嵌套子件，父子校验和正文编码留在对应驱动。"""
        pending: deque[tuple[str | None, Child]] = deque([(None, Child(self.sid))])
        seen: dict[str, str | None] = {}
        while pending:
            parent, child = pending.popleft()
            sid = child.id
            if parent and sid in self.members and sid != self.sid:
                continue
            if sid in seen:
                if seen[sid] != parent:
                    logger.warning("Conflicting or cyclic subagent %s under %s", sid, parent)
                    self.missing.append(sid)
                continue
            seen[sid] = parent
            body = None
            try:
                validate_native_id(sid)
                directory = self.root / "subagents" if parent else self.root
                directory.mkdir(exist_ok=True)
                stem = sid + suffix if parent else sid
                body = directory / f"{stem}.jsonl"
                children = list(write(sid, parent, body))
            except (ValueError, sqlite3.Error) as exc:
                if not parent:
                    raise ValueError(f"Invalid {self.framework} session {sid}: {exc}") from exc
                logger.warning("Missing subagent %s of %s: %s", sid, parent, exc)
                self.missing.append(sid)
                if body:
                    body.unlink(missing_ok=True)
                continue
            if parent:
                attrs = {
                    "name": child.name or sid,
                    "agentType": child.agent_type,
                    "toolUseId": child.tool_id,
                }
                meta = {
                    **attrs,
                    **envelope(
                        "cc-subagent-meta",
                        {**attrs, "subagentSessionId": sid, "parentSessionId": parent},
                    ),
                }
            else:
                meta = envelope(
                    "cc-session-meta",
                    {
                        "producer": "workflow-controller-run-export",
                        "framework": self.framework,
                        "sid": sid,
                    },
                )
            body.with_suffix(".meta.json").write_text(
                json.dumps(meta, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
            )
            pending.extend((sid, item) for item in children)
