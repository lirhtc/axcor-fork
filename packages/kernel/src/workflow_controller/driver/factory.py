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

import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import ModuleType

    from workflow_controller.driver.protocol import Driver
    from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder
    from workflow_controller.driver.transcript import TranscriptReader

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


def _claude() -> ModuleType:
    """只加载 Claude 包入口。"""
    import workflow_controller.driver.claude as package

    return package


def _opencode() -> ModuleType:
    """只加载 OpenCode 包入口。"""
    import workflow_controller.driver.opencode as package

    return package


def _codex() -> ModuleType:
    """只加载 Codex 包入口。"""
    import workflow_controller.driver.codex as package

    return package


def _dsh() -> ModuleType:
    """只加载 DSH 包入口。"""
    import workflow_controller.driver.dsh as package

    return package


def _claude_reader() -> type[TranscriptReader]:
    """按需加载 Claude 历史读取器。"""
    from workflow_controller.driver.claude.transcript import ClaudeReader

    return ClaudeReader


def _opencode_reader() -> type[TranscriptReader]:
    """按需加载 OpenCode 历史读取器。"""
    from workflow_controller.driver.opencode.transcript import OpenCodeReader

    return OpenCodeReader


def _codex_reader() -> type[TranscriptReader]:
    """按需加载 Codex 历史读取器。"""
    from workflow_controller.driver.codex.transcript import CodexReader

    return CodexReader


def _dsh_reader() -> type[TranscriptReader]:
    """按需加载 Dsh 历史读取器。"""
    from workflow_controller.driver.dsh.transcript import DshReader

    return DshReader


@dataclass(frozen=True)
class DriverSpec:
    """同一项定义负责执行、包级导出和只读历史。"""

    package_name: str
    package: Callable[[], ModuleType]
    class_name: str
    reader: Callable[[], type[TranscriptReader]]
    custom_provider: bool = False
    export_class: bool = True

    def driver_class(self) -> type[Driver]:
        """子包按需加载并缓存执行类。"""
        return getattr(self.package(), self.class_name)


DRIVERS = {
    "claude_sdk": DriverSpec("claude", _claude, "ClaudeSDKDriver", _claude_reader),
    "claude_cli": DriverSpec("claude", _claude, "ClaudeCLIDriver", _claude_reader),
    "opencode": DriverSpec(
        "opencode", _opencode, "OpenCodeDriver", _opencode_reader, custom_provider=True
    ),
    "codex_cli": DriverSpec("codex", _codex, "CodexCLIDriver", _codex_reader, custom_provider=True),
    "dsh": DriverSpec(
        "dsh", _dsh, "DshDriver", _dsh_reader, custom_provider=True, export_class=False
    ),
}
_ALIASES = {"claude_code": "claude_sdk"}


def canonical_driver_id(runtime: str) -> str:
    """将已选定的运行时别名转成稳定的工厂键，不读取环境。"""
    return _ALIASES.get(runtime, runtime) if isinstance(runtime, str) else runtime


def resolve_driver_id(runtime: str | None, *, driver_id: str | None = None) -> str:
    """恢复沿用已保存的驱动键，只有新选择才读取运行时覆盖。"""
    return canonical_driver_id(driver_id if driver_id is not None else resolve_runtime(runtime))


def _definition(key: str) -> DriverSpec:
    """显式绑定缺失时拒绝读写该原生会话。"""
    if not isinstance(key, str) or key not in DRIVERS:
        supported = ", ".join((*DRIVERS, *_ALIASES))
        raise ValueError(f"Unknown runtime: {key!r}. Supported: {supported}")
    return DRIVERS[key]


def get_provider_env_builder(runtime: str) -> ProviderEnvBuilder:
    """Get the driver's policy for an already resolved runtime without creating a driver."""
    spec = DRIVERS.get(canonical_driver_id(runtime))
    if spec and spec.custom_provider:
        return spec.driver_class().provider_env_builder
    from workflow_controller.driver.protocol import Driver

    return Driver.provider_env_builder


def get_transcript_reader(driver_id: str) -> TranscriptReader:
    """仅按已绑定的驱动取读取器，不使用执行默认值或环境覆盖。"""
    key = canonical_driver_id(driver_id)
    return _definition(key).reader()(key)


def create_driver(
    runtime: str | None = None,
    *,
    driver_id: str | None = None,
    for_provider_probe: bool = False,
    **kwargs: Any,
) -> Driver:
    """按绑定、环境、请求、全局配置的优先级创建执行器。"""
    resolved = resolve_driver_id(runtime, driver_id=driver_id)
    cli_wrapper = kwargs.pop("cli_wrapper", "")
    if cli_wrapper not in ("", "cpx"):
        raise ValueError(f"Unsupported CLI wrapper: {cli_wrapper!r}")
    spec = _definition(resolved)
    if cli_wrapper and resolved == "dsh":
        raise ValueError("dsh does not support cli_wrapper")
    if cli_wrapper and resolved != "claude_sdk":
        kwargs["command_prefix"] = [cli_wrapper]
    if resolved == "claude_cli":
        kwargs["for_provider_probe"] = for_provider_probe
    return spec.driver_class()(**kwargs)
