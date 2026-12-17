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

"""Driver factory."""

from __future__ import annotations

import importlib.util
import os
import shutil
from contextlib import contextmanager
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from workflow_controller.driver.registry import AgentFactory, AgentRegistry

if TYPE_CHECKING:
    from collections.abc import Iterator

    from workflow_controller.driver.protocol import Driver
    from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder

_config_runtime: str = "claude_sdk"


def set_config_runtime(runtime: str) -> None:
    """Set the default runtime from app config (workflow-controller.yaml)."""
    global _config_runtime
    _config_runtime = runtime


def resolve_runtime(runtime: str | None = None, *, default: str | None = None) -> str:
    """Effective runtime: WORKFLOW_CONTROLLER_DRIVER env var > explicit runtime > default/config.

    create_driver 与 session 侧的 runtime 判定共用此规则，否则
    runtime=None（约定用全局 runtime）时两边的结论会不一致。
    default 供调用方带自己的兜底（如 AuthRotator 的 self._runtime），
    缺省回落全局 config runtime。
    """
    resolved = os.environ.get("WORKFLOW_CONTROLLER_DRIVER", runtime or default or _config_runtime)
    return resolved or "claude_sdk"


def get_provider_env_builder(runtime: str) -> ProviderEnvBuilder:
    """Get the driver's policy for an already resolved runtime without creating a driver."""
    override = active_registry().environment(runtime)
    if override is not None:
        return override
    from workflow_controller.driver.protocol import Driver

    return Driver.provider_env_builder


def create_driver(
    runtime: str | None = None, *, for_provider_probe: bool = False, **kwargs: Any
) -> Driver:
    """Create a Driver instance for the given runtime.

    Priority: WORKFLOW_CONTROLLER_DRIVER env var > config runtime > default.

    ``for_provider_probe`` 将 Claude CLI 查询限制为凭证和模型探测。

    Supported runtimes:
    - claude_sdk / claude_code: Claude Agent SDK (in-process)
    - claude_cli: Claude CLI (subprocess, supports OAuth via CLAUDE_CODE_OAUTH_TOKEN)
    - opencode: opencode CLI (subprocess; GLM / third-party endpoints)
    - codex_cli: OpenAI Codex CLI (subprocess `codex exec --json`)
    - dsh: DeepSeek Harness headless CLI (subprocess, optional runtime binary)
    """
    resolved = resolve_runtime(runtime)
    cli_wrapper = kwargs.pop("cli_wrapper", "")
    if cli_wrapper not in ("", "cpx"):
        raise ValueError(f"Unsupported CLI wrapper: {cli_wrapper!r}")
    return active_registry().create(
        resolved, for_provider_probe=for_provider_probe, cli_wrapper=cli_wrapper, **kwargs
    )


def _sdk(*, cli_wrapper: str, for_provider_probe: bool, **kwargs: Any) -> Driver:
    """Keep wrapper and probe arguments out of the SDK constructor."""
    from workflow_controller.driver.claude_sdk import ClaudeSDKDriver

    return ClaudeSDKDriver(**kwargs)


def _claude(*, cli_wrapper: str, **kwargs: Any) -> Driver:
    """Only the Claude CLI receives the provider-probe option."""
    from workflow_controller.driver.claude_cli import ClaudeCLIDriver

    if cli_wrapper:
        kwargs["command_prefix"] = [cli_wrapper]
    return ClaudeCLIDriver(**kwargs)


def _opencode(*, cli_wrapper: str, for_provider_probe: bool, **kwargs: Any) -> Driver:
    """Construct OpenCode on demand."""
    from workflow_controller.driver.opencode import OpenCodeDriver

    if cli_wrapper:
        kwargs["command_prefix"] = [cli_wrapper]
    return OpenCodeDriver(**kwargs)


def _codex(*, cli_wrapper: str, for_provider_probe: bool, **kwargs: Any) -> Driver:
    """Construct Codex on demand."""
    from workflow_controller.driver.codex_cli import CodexCLIDriver

    if cli_wrapper:
        kwargs["command_prefix"] = [cli_wrapper]
    return CodexCLIDriver(**kwargs)


def _dsh(*, cli_wrapper: str, for_provider_probe: bool, **kwargs: Any) -> Driver:
    """Reject unsupported options before loading the optional driver."""
    if cli_wrapper:
        raise ValueError("dsh does not support cli_wrapper")
    from workflow_controller.driver.dsh import DshDriver

    return DshDriver(**kwargs)


def _opencode_env() -> ProviderEnvBuilder:
    """Load the OpenCode environment policy without creating a driver."""
    from workflow_controller.driver.opencode import OpenCodeDriver

    return OpenCodeDriver.provider_env_builder


def _codex_env() -> ProviderEnvBuilder:
    """Load the Codex environment policy without creating a driver."""
    from workflow_controller.driver.codex_cli import CodexCLIDriver

    return CodexCLIDriver.provider_env_builder


def _dsh_env() -> ProviderEnvBuilder:
    """Load the DSH environment policy without creating a driver."""
    from workflow_controller.driver.dsh import DshDriver

    return DshDriver.provider_env_builder


_DEFAULT_REGISTRY = AgentRegistry(
    [
        AgentFactory(
            "claude_sdk",
            _sdk,
            aliases=("claude_code",),
            probe=lambda: importlib.util.find_spec("claude_agent_sdk") is not None,
        ),
        AgentFactory("claude_cli", _claude, probe=lambda: shutil.which("claude") is not None),
        AgentFactory(
            "opencode",
            _opencode,
            probe=lambda: shutil.which("opencode") is not None,
            environment=_opencode_env,
        ),
        AgentFactory(
            "codex_cli",
            _codex,
            probe=lambda: shutil.which("codex") is not None,
            environment=_codex_env,
        ),
        AgentFactory(
            "dsh",
            _dsh,
            probe=lambda: shutil.which(os.environ.get("DSH_BIN") or "dsh") is not None,
            environment=_dsh_env,
        ),
    ]
)
_registry = ContextVar("agent_registry", default=_DEFAULT_REGISTRY)


def active_registry() -> AgentRegistry:
    """Select the host manifest for this execution context."""
    return _registry.get()


@contextmanager
def using_registry(registry: AgentRegistry) -> Iterator[None]:
    """Inject a trusted manifest for the current task and its children."""
    token = _registry.set(registry)
    try:
        yield
    finally:
        _registry.reset(token)
