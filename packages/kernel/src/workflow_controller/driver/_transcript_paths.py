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

"""原生会话文件与 cpx 捕获共用的路径检查和 JSONL 读取。"""

from __future__ import annotations

import gzip
import io
import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterator
    from typing import BinaryIO


def is_file(path: Path) -> bool:
    """探查其他用户的目录时，权限不足的路径也视为不可用。"""
    try:
        return path.is_file()
    except OSError:
        return False


def is_safe_session_id(session_id: str) -> bool:
    """会话 id 仅作单段文件名：拒绝空值、路径穿越与 glob 元字符。

    glob 元字符（``*`` / ``?`` / ``[``）会被后续跨项目查找的 glob 解释，须在此拦截，
    避免 ``session_id`` 成为带通配的匹配模式命中非目标会话。
    """
    if not session_id or session_id in {".", ".."}:
        return False
    if Path(session_id).name != session_id:
        return False
    return not any(ch in session_id for ch in "*?[")


def _open_jsonl(path: Path) -> BinaryIO | gzip.GzipFile:
    """按捕获文件后缀解压，7z 只读标准输出，不在工作区解包。"""
    if path.suffix == ".gz":
        return gzip.open(path, "rb")
    if path.suffix != ".7z":
        return path.open("rb")
    if not path.is_file():
        raise FileNotFoundError(path)
    # 只读捕获同名成员，不能拼接归档中其他会话的 JSONL。
    member = ["--", str(path.resolve()), path.stem]
    seven_zip = shutil.which("7zz") or shutil.which("7z")
    if seven_zip:
        command = [seven_zip, "x", "-so", "-y", "-spd", *member]
    elif tool := shutil.which("bsdtar"):
        command = [tool, "-xOf", str(path.resolve()), "--", path.stem]
    else:
        raise OSError("Reading .jsonl.7z requires 7z, 7zz or bsdtar")
    result = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, timeout=30)
    if result.returncode:
        raise ValueError(f"Cannot read JSONL from {path}")
    # 7z 找不到指定成员时也可能成功退出。只在空输出时核对成员列表。
    if seven_zip and not result.stdout:
        listing = subprocess.run(
            [seven_zip, "l", "-slt", "-ba", "-sccUTF-8", "-spd", *member],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
        )
        if listing.returncode or f"Path = {path.stem}".encode() not in listing.stdout.splitlines():
            raise ValueError(f"Cannot read JSONL from {path}")
    return io.BytesIO(result.stdout)


def _incomplete_tail(exc: json.JSONDecodeError | UnicodeDecodeError) -> bool:
    """只跳过因 EOF 缺字节或缺结束符的记录，语法错误照常报告。"""
    if isinstance(exc, UnicodeDecodeError):
        return exc.reason == "unexpected end of data"
    if exc.pos == len(exc.doc) or exc.msg.startswith("Unterminated string"):
        return True
    tail = exc.doc[exc.pos :]
    if exc.msg == "Expecting value":
        return tail == "-" or any(literal.startswith(tail) for literal in ("null", "true", "false"))
    if exc.msg == r"Invalid \uXXXX escape":
        # Python 3.12 在第四位后立即遇到 EOF 时也报告转义不完整。
        return re.fullmatch(r"u[0-9a-fA-F]{0,4}", tail) is not None
    if exc.msg == "Expecting ',' delimiter" and re.fullmatch(r"\.|[eE][+-]?", tail):
        # 解析器把未写完的小数或指数视作数字后的多余字符。补一位后应能读到末尾。
        try:
            json.loads(exc.doc + "0")
        except json.JSONDecodeError as retry:
            return retry.pos == len(retry.doc)
    return False


def iter_jsonl(path: Path) -> Iterator[dict[str, Any]]:
    """按顺序读完整记录；活动会话正在追加的末行留到下次再读。"""
    with _open_jsonl(path) as stream:
        for number, line in enumerate(stream, 1):
            raw = line.lstrip()
            if not raw or raw.startswith(b"#"):
                continue
            try:
                row = json.loads(raw)
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                if not line.endswith(b"\n") and raw.startswith(b"{") and _incomplete_tail(exc):
                    return
                raise ValueError(f"Invalid JSONL at {path}, line {number}") from exc
            if not isinstance(row, dict):
                raise ValueError(f"Expected JSON object at {path}, line {number}")
            yield row
