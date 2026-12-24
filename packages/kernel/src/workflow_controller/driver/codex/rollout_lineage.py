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

"""根据 Codex 文件头还原普通 fork 可见的历史前缀，仅供离线读取。"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from workflow_controller.driver._transcript_paths import is_safe_session_id, iter_jsonl
from workflow_controller.driver.codex.rollout_parser import RolloutItem, decode_record, parse_record

if TYPE_CHECKING:
    from collections.abc import Iterator
    from io import BufferedIOBase
    from pathlib import Path


@dataclass(frozen=True)
class _Prefix:
    """引用指向物理 rollout，字节和序号的上界均不包含在内。"""

    rollout_id: str
    end_ordinal: int
    end_byte: int


def _parent(meta: dict[str, Any], path: Path) -> _Prefix | None:
    """没有 history_base 时历史已在文件中，不能按 forked_from_id 再拼一次。"""
    base = meta.get("history_base")
    if base is None:
        return None
    if not isinstance(base, dict):
        raise ValueError("Invalid Codex history_base")
    target = base.get("thread_id")
    end = base.get("end_ordinal_exclusive")
    offset = base.get("end_byte_offset")
    if not isinstance(target, str) or not is_safe_session_id(target):
        raise ValueError("Invalid Codex history_base rollout ID")
    if type(end) is not int or end <= 0 or type(offset) is not int or not 0 < offset <= sys.maxsize:
        raise ValueError("Invalid Codex history_base bounds")
    if meta.get("attached_thread") and meta.get("forked_from_id"):
        # revert 后可能先引用本线程较早的物理文件，再到达应隐藏的父历史。
        cutoff = meta.get("forked_from_ordinal_exclusive")
        if cutoff is None and (
            target == meta["forked_from_id"] or _stem(path).endswith(meta["id"])
        ):
            cutoff = end
        if type(cutoff) is int and end <= cutoff:
            return None
    return _Prefix(target, end, offset)


def _stem(path: Path) -> str:
    """去掉普通或压缩文件的后缀，保留物理 ID。"""
    return path.name.removesuffix(".zst").removesuffix(".jsonl")


def _candidates(path: Path) -> Iterator[Path]:
    """只在当前 Codex home 的会话目录内查找，独立导出的文件只查同目录。"""
    root = next((p for p in path.parents if p.name in ("sessions", "archived_sessions")), None)
    roots = (
        (root.parent / "sessions", root.parent / "archived_sessions") if root else (path.parent,)
    )
    for folder in roots:
        if not folder.is_dir() or folder.is_symlink():
            continue
        for candidate in folder.glob("**/rollout-*.jsonl*" if root else "*.jsonl*"):
            if not candidate.name.endswith((".jsonl", ".jsonl.zst")):
                continue
            if candidate.is_symlink() or not candidate.is_file():
                continue
            if candidate.suffix == ".zst" and candidate.with_suffix("").is_file():
                continue
            yield candidate


def _find_source(files: list[Path], target: str) -> Path:
    """revert 生成的文件名末尾为 <thread_id>_<rollout_id>。"""
    matches = [
        p for p in files if _stem(p) == target or _stem(p).endswith(("-" + target, "_" + target))
    ]
    if not matches:
        raise FileNotFoundError(f"Missing Codex history_base rollout {target}")
    if len(matches) != 1:
        raise ValueError(f"Ambiguous Codex history_base rollout {target}")
    return matches[0]


def _prefix_records(path: Path, prefix: _Prefix) -> Iterator[dict[str, Any]]:
    """精确读取冻结范围，父会话后续追加的行即使损坏也不影响本分支。"""
    source: BufferedIOBase
    if path.suffix == ".zst":
        if sys.version_info >= (3, 14):
            from compression import zstd
        else:
            from backports import zstd
        source = zstd.open(path, "rb")
    else:
        if prefix.end_byte > path.stat().st_size:
            raise ValueError(f"Codex history_base exceeds {path}")
        source = path.open("rb")
    with source as stream:
        remaining = prefix.end_byte
        next_ordinal = 0
        while remaining:
            line = stream.readline(remaining)
            if not line or not line.endswith(b"\n"):
                raise ValueError(f"Invalid Codex history_base byte boundary in {path}")
            remaining -= len(line)
            record = decode_record(line)
            ordinal = record.get("ordinal")
            if type(ordinal) is not int or not 0 <= ordinal < prefix.end_ordinal:
                raise ValueError(f"Invalid Codex history_base ordinal in {path}")
            next_ordinal = ordinal + 1
            yield record
        if next_ordinal != prefix.end_ordinal:
            raise ValueError(f"Inconsistent Codex history_base bounds in {path}")


def _metadata(record: dict[str, Any] | None, sid: str | None = None) -> dict[str, Any]:
    """首行决定文件身份，复制进来的祖先头不改变当前线程。"""
    meta = record.get("payload") if record and record.get("type") == "session_meta" else None
    if not isinstance(meta, dict) or not isinstance(meta.get("id"), str) or not meta["id"]:
        raise ValueError("Invalid Codex main session metadata")
    source = meta.get("thread_source")
    if (
        (sid is not None and meta["id"] != sid)
        or source == "subagent"
        or (isinstance(source, dict) and "subagent" in source)
    ):
        raise ValueError(f"Invalid Codex main session metadata for {sid}")
    return meta


def _items(records: Iterator[dict[str, Any]], meta: dict[str, Any]) -> Iterator[RolloutItem]:
    """复制型 fork 允许已声明的父头及其祖先，其他会话切换仍报错。"""
    owners = {meta["id"]}
    parent = meta.get("forked_from_id") if not meta.get("history_base") else None
    if isinstance(parent, str) and parent:
        owners.add(parent)
    ordinals: set[int] = set()
    for record in records:
        if record.get("type") == "session_meta":
            copied = _metadata(record)
            if copied["id"] not in owners:
                raise ValueError("Codex session ID mismatch")
            ancestor = copied.get("forked_from_id")
            if copied["id"] != meta["id"] and isinstance(ancestor, str) and ancestor:
                owners.add(ancestor)
            continue
        for owner in owners:
            item = parse_record(record, thread_id=owner)
            if item is not None:
                break
        else:
            continue
        ordinal = record.get("ordinal")
        if type(ordinal) is int:
            if ordinal in ordinals:
                continue
            ordinals.add(ordinal)
        if item.kind is None:
            raise ValueError("Missing Codex item type")
        yield item


def history_segments(
    path: Path, sid: str
) -> Iterator[tuple[dict[str, Any], Iterator[RolloutItem]]]:
    """从叶子沿引用回溯，再按祖先到叶子的顺序读取每段的本地记录。"""
    path = path.resolve()
    records = iter_jsonl(path)
    meta = _metadata(next(records, None), sid)
    segments = [(meta, records)]
    seen = {path}
    files = None
    prefix = _parent(meta, path)
    while prefix is not None:
        if files is None:
            files = list(_candidates(path))
        path = _find_source(files, prefix.rollout_id)
        if path in seen:
            raise ValueError("Cyclic Codex history_base")
        seen.add(path)
        records = _prefix_records(path, prefix)
        meta = _metadata(next(records, None))
        if meta.get("history_mode", "paginated") != "paginated":
            raise ValueError("Invalid Codex history_base history mode")
        stem = _stem(path)
        if stem.endswith("_" + prefix.rollout_id):
            owner_matches = stem.endswith(f"-{meta['id']}_{prefix.rollout_id}")
        else:
            owner_matches = meta["id"] == prefix.rollout_id
        if not owner_matches:
            raise ValueError("Codex history_base owner mismatch")
        segments.append((meta, records))
        parent = _parent(meta, path)
        if parent is not None and parent.end_ordinal >= prefix.end_ordinal:
            raise ValueError("Codex history_base exceeds inherited history")
        prefix = parent
    for metadata, source in reversed(segments):
        yield metadata, _items(source, metadata)
