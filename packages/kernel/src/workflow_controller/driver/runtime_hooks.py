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

"""Explicit, awaited decisions for a single active driver turn."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal

from workflow_controller.driver.hooks import CodexHookConfigWriter
from workflow_controller.hooks.hook_config import HookConfigGenerator

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from pathlib import Path

HookKind = Literal["pre_tool_use", "stop"]
Decision = dict[str, Any] | None


@dataclass(frozen=True)
class HookCall:
    """Identity and deadline captured when the driver asks for a decision."""

    kind: HookKind
    session_id: str
    caller: str
    iteration: int
    request_id: str
    deadline: float | None
    data: dict[str, Any]


class RuntimeHooks:
    """Dispatch to an explicit handler or to one awaited compatibility callback."""

    def __init__(self) -> None:
        """Keep one decision source per hook kind."""
        self._handlers: dict[
            HookKind, tuple[Callable[[HookCall], Awaitable[Decision]], float | None]
        ] = {}
        self._requests: dict[str, tuple[int, dict[tuple[str, str], asyncio.Future[Decision]]]] = {}

    def register(
        self,
        kind: HookKind,
        handler: Callable[[HookCall], Awaitable[Decision]],
        *,
        timeout: float | None = None,
    ) -> None:
        """Register a single authoritative handler with an optional time budget."""
        if kind in self._handlers:
            raise ValueError(f"duplicate hook: {kind}")
        self._handlers[kind] = handler, timeout

    def forget(self, session_id: str) -> None:
        """Drop replies on release, invalidating outstanding decisions."""
        self._requests.pop(session_id, None)

    async def invoke(
        self,
        kind: HookKind,
        session_id: str,
        caller: str,
        data: dict[str, Any],
        *,
        current_iteration: Callable[[], int],
        legacy: Callable[[], Awaitable[Decision]],
    ) -> Decision:
        """Await the approval before returning control to the tool caller."""
        iteration = current_iteration()
        boundary = self._requests.get(session_id)
        if boundary is None or boundary[0] != iteration:
            boundary = (iteration, {})
            self._requests[session_id] = boundary
        request_id = str(data.get("tool_use_id") or "") if kind == "pre_tool_use" else ""
        key = (caller, request_id)
        loop = asyncio.get_running_loop()
        future = None
        if request_id:
            if key in boundary[1]:
                return await asyncio.shield(boundary[1][key])
            future = loop.create_future()
            boundary[1][key] = future
        try:
            handler, timeout = self._handlers.get(kind, (None, None))
            if handler is None:
                result = await legacy()
            else:
                deadline = None if timeout is None else loop.time() + timeout
                call = HookCall(kind, session_id, caller, iteration, request_id, deadline, data)
                async with asyncio.timeout_at(deadline):
                    result = await handler(call)
                if deadline is not None and loop.time() >= deadline:
                    raise TimeoutError("hook decision expired")
            if current_iteration() != iteration or self._requests.get(session_id) is not boundary:
                if handler is None and kind == "stop":
                    return None  # 旧 Stop 在会话释放后忽略审查结果。
                raise RuntimeError("hook turn expired")
        except asyncio.CancelledError:
            if future is not None:
                future.cancel()
            raise
        except Exception as exc:
            if future is not None:
                future.set_exception(exc)
                future.exception()  # A duplicate waiter is optional.
            raise
        if future is not None:
            future.set_result(result)
        return result


def prepare_cli_hooks(
    runtime: str | None,
    project: Callable[[], Path | None],
    endpoint: Callable[[], tuple[str, int]],
) -> Callable[[], bool] | None:
    """Install and validate managed files using the live project and endpoint."""
    if runtime not in {"codex_cli", "claude_cli"}:
        return None
    root = project()
    if root is None:
        return None
    if runtime == "codex_cli":
        CodexHookConfigWriter().prepare(root)

    def valid() -> bool:
        """Check again at launch because the active project or server may have changed."""
        current = project()
        if current is None:
            return False
        if runtime == "codex_cli":
            return CodexHookConfigWriter().is_managed(current)
        host, port = endpoint()
        return HookConfigGenerator(host=host, port=port).has_managed_hooks(current)

    return valid
