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

"""保留直接读取 Claude 文件和查询子会话的入口。"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING

from workflow_controller.driver.claude.transcript import load_transcript

if TYPE_CHECKING:
    from workflow_controller.transcript.types import RawInteraction

logger = logging.getLogger(__name__)


def read_session(file_path: str, session_id: str) -> list[RawInteraction]:
    """原有调用方用空列表表示文件缺失、为空或无法解析。"""
    if not file_path:
        return []
    try:
        return load_transcript(Path(file_path), session_id).interactions
    except (OSError, ValueError):
        return []


def list_subagent_sessions(file_path: str, session_id: str) -> list[tuple[str, str]]:
    """Find subagent .jsonl files at <parentDir>/<sessionId>/subagents/."""
    parent = Path(file_path).parent if Path(file_path).is_file() else Path(file_path)
    sub_dir = parent / session_id / "subagents"
    if not sub_dir.is_dir():
        return []
    return [(f.stem, str(f)) for f in sorted(sub_dir.glob("*.jsonl"))]


def collect_tool_use_mappings(file_path: str, session_id: str) -> dict[str, str]:
    """从 subagent meta.json 建 toolUseId → subagentSessionId 映射（文件名即会话 id）。"""
    parent = Path(file_path).parent if Path(file_path).is_file() else Path(file_path)
    sub_dir = parent / session_id / "subagents"
    mapping: dict[str, str] = {}
    if not sub_dir.is_dir():
        return mapping
    for meta_file in sub_dir.glob("*.meta.json"):
        try:
            data = json.loads(meta_file.read_text(encoding="utf-8"))
            tool_use_id = data.get("toolUseId")
            subagent_sid = meta_file.stem  # filename without .meta.json
            if tool_use_id and subagent_sid:
                mapping[tool_use_id] = subagent_sid
        except Exception:
            logger.debug("subagent meta 文件 %s 解析失败，跳过", meta_file.name)
    return mapping
