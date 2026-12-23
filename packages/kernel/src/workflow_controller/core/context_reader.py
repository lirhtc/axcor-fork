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

"""Read main and subagent context from supported runtime records."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from workflow_controller.driver.factory import get_transcript_reader

if TYPE_CHECKING:
    from pathlib import Path


def __getattr__(name: str) -> Any:
    """兼容早期按文件调用的辅助函数，仅显式导入这些旧名称时加载对应读取器。"""
    if name in ("claude_main_transcript_path", "claude_transcript_path", "read_claude_context"):
        return getattr(get_transcript_reader("claude_sdk"), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def read_opencode_context(agent_id: str, parent_id: str, env: dict[str, str] | None = None) -> int:
    """兼容原生 OpenCode 子代理采样入口。"""
    return read_subagent_context("opencode", ".", parent_id, agent_id, env)


def _sample(
    runtime: str, cwd: str, native_id: str, parent_id: str | None, env: dict[str, str] | None
) -> int:
    """未知运行时或暂时不可读的日志仍按无采样处理。"""
    try:
        return get_transcript_reader(runtime).read_context(cwd, native_id, env, parent_id=parent_id)
    except (ValueError, OSError):
        return 0


def read_main_context(
    runtime: str, cwd: str, session_id: str, env: dict[str, str] | None = None
) -> int:
    """读取主会话的已结算输入量。"""
    return _sample(runtime, cwd, session_id, None, env)


def read_subagent_context(
    runtime: str, cwd: str, parent_id: str, agent_id: str, env: dict[str, str] | None = None
) -> int:
    """缺少父 ID 时不允许按主会话读取。"""
    return _sample(runtime, cwd, agent_id, parent_id, env) if parent_id else 0


def _snapshot(
    runtime: str,
    cwd: str,
    native_id: str,
    parent_id: str | None,
    target: Path,
    env: dict[str, str] | None,
) -> bool:
    """由当前运行时决定如何复制原生记录。"""
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        return get_transcript_reader(runtime).snapshot(
            cwd, native_id, target, env, parent_id=parent_id
        )
    except (ValueError, OSError):
        return False


def snapshot_main_source(
    runtime: str, cwd: str, session_id: str, target: Path, env: dict[str, str] | None = None
) -> bool:
    """保存主会话快照。"""
    return _snapshot(runtime, cwd, session_id, None, target, env)


def snapshot_source(
    runtime: str,
    cwd: str,
    parent_id: str,
    agent_id: str,
    target: Path,
    env: dict[str, str] | None = None,
) -> bool:
    """保存指定父会话下的子代理快照。"""
    return _snapshot(runtime, cwd, agent_id, parent_id, target, env) if parent_id else False
