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

"""Runtime-agnostic sub-agent helpers shared by the cc and opencode drivers."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from workflow_controller.session.session import Session

_MAX_CONTENT_CHARS = 2000

# Hint-wrap block prepended to a subagent's system prompt (runtime-agnostic).
_HINT_HEADER = "## ⚠️ 本次会话用户补充指令（Workflow Controller 注入，优先级高于工作流默认）"
_HINT_FOOTER = "## ⚠️ 补充指令结束"


def wrap_subagent_hint(hint: str) -> str:
    return f"{_HINT_HEADER}\n{hint}\n{_HINT_FOOTER}"


def truncate_subagent_content(text: str, max_chars: int = _MAX_CONTENT_CHARS) -> str:
    """Cap subagent display text at ``max_chars`` with a trailing ellipsis.

    Shared by the transcript path (cc, via ``summarize_subagent_transcript``)
    and the inline-content path (opencode, via
    ``SubagentTracker.on_stop``) so both runtimes cap SUBAGENT event content at the
    same length for the Dashboard.
    """
    if len(text) > max_chars:
        return text[:max_chars] + "…"
    return text


def summarize_subagent_transcript(
    path: str,
    max_chars: int = _MAX_CONTENT_CHARS,
    *,
    driver_id: str | None = "claude_cli",
    session: Session | None = None,
    scan_user_homes: bool = False,
) -> tuple[int, str]:
    """按发起驱动读子代理摘要。旧的纯路径调用来自 Claude CLI 回调。"""
    from workflow_controller.driver.factory import get_transcript_reader

    if session is not None:
        driver_id = session.bound_driver_id
    if not path or not driver_id:
        return 0, ""
    try:
        reader = get_transcript_reader(driver_id)
    except ValueError:
        return 0, ""
    total_tokens, content = reader.summarize_subagent(
        Path(path), session=session, scan_user_homes=scan_user_homes
    )
    return total_tokens, truncate_subagent_content(content, max_chars)
