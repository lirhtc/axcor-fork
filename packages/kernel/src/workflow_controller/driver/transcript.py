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

"""只读历史正文，以及仅供导入消费的结算记录。"""

from __future__ import annotations

import json
import os
import stat
from abc import ABC, abstractmethod
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Any, ClassVar, Literal, TypeGuard, final

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Iterator
    from io import BufferedIOBase
    from typing import IO

    from workflow_controller.driver.session_unit import SessionUnit
    from workflow_controller.session.session import Session
    from workflow_controller.transcript.types import TokenUsage


Role = Literal["user", "assistant", "system"]


@dataclass(frozen=True)
class Message:
    """一个来源时间下按原序排列的正文块。"""

    role: Role
    content: list[dict[str, Any]]
    timestamp: datetime | None = None
    session_id: str | None = None
    parent_session_id: str | None = None
    framework: str | None = None
    id: str | None = None
    model: str | None = None
    provider_id: str | None = None
    usage: TokenUsage | None = None
    duration_ms: int | None = None
    stop_reason: str | None = None


@dataclass(frozen=True)
class StepFinish:
    """导入专用，允许连续出现且不要求有关联正文。"""

    usage: dict[str, Any]
    timestamp: datetime | None
    cost: float = 0.0
    is_error: bool = False
    num_turns: int = 1


@dataclass(frozen=True)
class ImportedTask:
    """原生导入中已完成的子任务，仅用于投影现有开始和停止事件。"""

    agent_id: str
    agent_type: str
    text: str


@dataclass
class ImportData:
    """一次原生导入的元信息和已校验记录，解析成功后才创建本地会话。"""

    title: str = ""
    cwd: str = ""
    model: str = ""
    emit_init: bool = False
    records: list[Message | StepFinish | ImportedTask] = field(default_factory=list)
    created: datetime | None = None


@dataclass(frozen=True)
class TranscriptReader(ABC):
    """共享绑定检查，具体读取器仅实现本驱动的来源和解码。"""

    driver_id: str
    framework: ClassVar[str]

    def query_path(self, cwd: Path, env: dict[str, str]) -> Path | None:
        """执行时记录依赖环境的来源。已有固定位置的驱动无需另存。"""
        return None

    def summary(self, session: Session) -> tuple[str, str]:
        """仅补充可轻量查询的原生标题、模型。空值沿用本地信息。"""
        return "", ""

    def list_importable(
        self, directory: str = "", *, scan_user_homes: bool = False
    ) -> list[dict[str, Any]]:
        """列出授权范围内可导入的主会话。"""
        return []

    def read_import(
        self, native_id: str, directory: str = "", *, scan_user_homes: bool = False
    ) -> tuple[Path, ImportData]:
        """返回实际来源和按序解码的记录，未实现原生导入时拒绝。"""
        raise ValueError(f"Import not supported for {self.driver_id}")

    def summarize_subagent(
        self, path: Path, *, session: Session | None = None, scan_user_homes: bool = False
    ) -> tuple[int, str]:
        """从子代理回调提供的文件提取输出量和文本，无文件摘要时返回空值。"""
        return 0, ""

    def read_context(
        self,
        cwd: str,
        native_id: str,
        env: dict[str, str] | None,
        *,
        parent_id: str | None = None,
    ) -> int:
        """实时读取最近一次已结算的输入量，未支持采样的驱动返回 0。"""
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
        """按原格式保存主会话或指定父会话的子代理快照。"""
        return False

    def _check_import(self, path: Path, scan_user_homes: bool) -> None:
        """需要额外授权的导入位置在每次读取时复查。"""
        return None

    @abstractmethod
    def _load(
        self, session: Session, native_id: str, path: Path | None, cwd: str
    ) -> Generator[Message]:
        """只读本驱动的已确认来源，按原生顺序返回正文。"""

    def _binding(self, session: Session, scan_user_homes: bool) -> tuple[str, Path | None, str]:
        """历史与导出都从持久化绑定出发，不查今天的默认驱动。"""
        from workflow_controller.driver.factory import DRIVERS, canonical_driver_id

        bound = session.bound_driver_id
        key = canonical_driver_id(bound) if isinstance(bound, str) else None
        spec = DRIVERS.get(self.driver_id)
        if not spec or key != self.driver_id or spec.reader() is not type(self):
            raise ValueError("Transcript driver mismatch")
        native_id = validate_native_id(session.native_session_id)
        if session.config.cli_wrapper:
            raise ValueError("Unsupported transcript wrapper")
        path, cwd = bound_source(session)
        if path and session.transcript_source and session.transcript_source["origin"] == "import":
            self._check_import(path, scan_user_homes)
        return native_id, path, cwd

    @final
    def load(self, session: Session, *, scan_user_homes: bool = False) -> Iterable[Message]:
        """按原生消息顺序读取，不在读取器上保存会话状态。"""
        native, path, cwd = self._binding(session, scan_user_homes)
        return self._identified(self._load(session, native, path, cwd), native)

    def _identified(self, messages: Generator[Message], native: str) -> Iterator[Message]:
        """在公共出口补齐原生身份，提前结束也释放只读事务。"""
        with closing(messages):
            for message in messages:
                yield replace(message, session_id=native, framework=self.framework)

    @final
    def persist(
        self,
        session: Session,
        sessions_root: Path,
        *,
        members: frozenset[str] = frozenset(),
        scan_user_homes: bool = False,
    ) -> list[str]:
        """原子发布单个会话目录，返回缺失的子代理 ID。"""
        from workflow_controller.driver.session_unit import SessionUnit

        native, path, cwd = self._binding(session, scan_user_homes)
        sessions_root.mkdir(exist_ok=True, parents=True)
        if sessions_root.is_symlink():
            raise ValueError("Unsafe session destination")
        with TemporaryDirectory(dir=sessions_root) as staging:
            unit = SessionUnit(Path(staging).resolve(), native, self.framework, members)
            self._persist(session, unit, path, cwd)
            unit.root.rename(sessions_root / f"{native}.native")
            return list(dict.fromkeys(unit.missing))

    @abstractmethod
    def _persist(self, session: Session, unit: SessionUnit, path: Path | None, cwd: str) -> None:
        """在同一个确定的原生来源中保存主件与子件。"""


def is_message_role(value: Any) -> TypeGuard[Role]:
    """区分非消息事件与缺失或损坏的角色。"""
    if not isinstance(value, str):
        raise ValueError("Invalid transcript role")
    return value in ("user", "assistant", "system")


def validate_native_id(value: str | None) -> str:
    """原生 ID 必须是单一文件名，不能是路径或通配模式。"""
    from workflow_controller.transcript.sources import is_safe_session_id

    if not isinstance(value, str) or not is_safe_session_id(value):
        raise ValueError("Invalid native session ID")
    return value


def object_field(value: Any, field: str) -> dict[str, Any]:
    """拒绝损坏的嵌套 JSON 对象。"""
    if not isinstance(value, dict):
        raise ValueError(f"Invalid transcript object: {field}")
    return value


def content_blocks(value: Any) -> Iterator[dict[str, Any]]:
    """检查按类型区分的原生块列表，未知块留给各驱动决定是否支持。"""
    if not isinstance(value, list):
        raise ValueError("Invalid transcript content")
    for block in value:
        if not isinstance(block, dict) or not isinstance(block.get("type"), str):
            raise ValueError("Invalid transcript block")
        yield block


def tool_use(name: Any, block: dict | None = None) -> dict[str, Any]:
    """调用必须有名称，ID 和输入只按证据附加。"""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Missing tool name")
    use = {"type": "tool_use", "name": name}
    if block:
        use.update({k: block[k] for k in ("id", "input") if k in block})
        if isinstance(block.get("status"), str):
            use["state"] = block["status"]
    return use


def tool_result(data: dict[str, Any], *, key: str, output: str) -> dict[str, Any]:
    """原生返回值按实有键复制，显式空结果与缺失结果分开。"""
    block: dict[str, Any] = {"type": "tool_result"}
    if key in data:
        block["tool_use_id"] = data[key]
    if output in data:
        block["content"] = data[output]
    return block


def result_text(value: Any) -> str:
    """导入事件使用文本，普通读取仍保留原始结构化结果。"""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        texts = [
            b["text"]
            for b in value
            if isinstance(b, dict) and b.get("type") == "text" and isinstance(b.get("text"), str)
        ]
        if texts:
            return "\n".join(texts)
    return json.dumps(value, ensure_ascii=False) if value is not None else ""


def same_directory(first: str | None, second: str | None) -> bool:
    """项目目录以规范路径比较，允许 macOS 等平台的目录别名。"""
    return absolute_path(first).resolve() == absolute_path(second).resolve()


def bound_source(session: Session) -> tuple[Path | None, str]:
    """摘要和正文检查同一份来源，只有旧行可回退到明确保存的环境覆盖。"""
    source = session.transcript_source
    if source is None:
        return None, session.config.cwd
    if (
        not isinstance(source, dict)
        or source.get("driver_id") != session.bound_driver_id
        or source.get("native_id") != session.native_session_id
        or source.get("origin") not in ("query", "import")
    ):
        raise ValueError("Transcript source binding mismatch")
    path = absolute_path(source.get("path"))
    cwd = absolute_path(source.get("cwd"))
    requested = Path(session.config.cwd)
    if (
        path != path.resolve()
        or cwd != cwd.resolve()
        or (requested.is_absolute() and cwd != requested.resolve())
    ):
        raise ValueError("Transcript source path changed")
    return path, str(cwd)


def absolute_path(value: str | None) -> Path:
    """不使用当前工作目录或当前用户去补全缺失的原生来源。"""
    path = Path(value) if isinstance(value, str) else None
    if path is None or not path.is_absolute() or ".." in path.parts:
        raise ValueError("Missing or invalid absolute transcript source")
    return path


def checked_file(root: Path, path: Path) -> Path:
    """拒绝链接越过已确认的根目录。"""
    resolved = path.resolve()
    if (
        root.is_symlink()
        or not path.is_file()
        or resolved != root.resolve() / path.relative_to(root)
    ):
        raise ValueError("Missing or unsafe transcript file")
    return resolved


@contextmanager
def native_stream(path: Path) -> Iterator[IO[bytes] | BufferedIOBase]:
    """只打开已验证的常规文件，核对打开前后和读取结束时的文件身份。"""
    if path.resolve() != path or not path.is_file():
        raise ValueError("Unsafe transcript path")
    before = path.stat()
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with ExitStack() as stack:
        # 逐层打开而非仅检查最后一段，防止校验后父目录被替换为链接。
        parent = None
        if os.open in os.supports_dir_fd and hasattr(os, "O_NOFOLLOW"):
            for part in path.parent.parts:
                parent = os.open(part, flags | os.O_DIRECTORY, dir_fd=parent)
                stack.callback(os.close, parent)
        fd = os.open(path.name if parent is not None else path, flags, dir_fd=parent)
        raw = stack.enter_context(os.fdopen(fd, "rb"))
        opened = os.fstat(raw.fileno())
        if (
            not stat.S_ISREG(opened.st_mode)
            or path.resolve() != path
            or not os.path.samestat(before, opened)
        ):
            raise ValueError("Transcript changed before read")
        if path.suffix == ".zstd":
            import sys

            if sys.version_info >= (3, 14):
                from compression import zstd
            else:
                from backports import zstd
            try:
                with zstd.ZstdFile(raw) as stream:
                    yield stream
            except (EOFError, zstd.ZstdError) as exc:
                raise ValueError("Invalid compressed transcript") from exc
        else:
            yield raw
        after = path.stat()
        if (
            path.resolve() != path
            or not os.path.samestat(before, after)
            or (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns)
        ):
            raise ValueError("Transcript changed during read")


def jsonl_rows(
    path: Path, *, require_lf: bool = False, recover: bool = False
) -> Iterator[dict[str, Any]]:
    """DSH 先检查 LF。Codex 兼容原生适配器对个别坏行的容错。"""
    import logging

    with native_stream(path) as stream:
        empty = True
        for number, line in enumerate(stream, 1):
            if require_lf and not line.endswith(b"\n"):
                raise ValueError(f"Unterminated transcript line {number}")
            if not line.strip() and not require_lf:
                continue
            try:
                row = json.loads(line.decode("utf-8"))
            except ValueError as exc:
                if recover and not empty:
                    logging.getLogger(__name__).warning(
                        "Preserved malformed row %d in %s", number, path.name
                    )
                    continue
                raise ValueError(f"Invalid transcript line {number}") from exc
            if not isinstance(row, dict):
                raise ValueError(f"Invalid transcript line {number}")
            empty = False
            yield row
        if empty:
            raise ValueError("Empty session file")


def timestamp(value: Any) -> datetime | None:
    """保留可确认的 ISO 时间或 Unix 毫秒时间。"""
    try:
        if isinstance(value, str) and not value.isdecimal():
            return datetime.fromisoformat(value)
        if type(value) in (int, float, str):
            return datetime.fromtimestamp(float(value) / 1000, UTC)
    except (ValueError, OverflowError, OSError):
        pass
    return None


def token_count(counts: dict, key: str) -> int:
    """缺失的分桶计为零，损坏的计数不能用于汇总。"""
    value = counts.get(key)
    if value is None:
        return 0
    if type(value) is not int or value < 0:
        raise ValueError(f"Invalid token count: {key}")
    return value


def input_tokens(*counts: Any) -> int:
    """实时采样只累加可解析的输入、缓存写和缓存读计数。"""
    total = 0
    for count in counts:
        try:
            total += int(count or 0)
        except (TypeError, ValueError):
            continue
    return total
