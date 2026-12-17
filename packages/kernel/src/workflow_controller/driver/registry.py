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

"""Registration of explicitly trusted agent factories."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from workflow_controller.driver.protocol import Driver
    from workflow_controller.driver.provider_env_builder import ProviderEnvBuilder


@dataclass(frozen=True)
class AgentFactory:
    """Metadata and delayed constructors, supplied only by the host."""

    name: str
    create: Callable[..., Driver]
    aliases: tuple[str, ...] = ()
    probe: Callable[[], bool] | None = None
    environment: Callable[[], ProviderEnvBuilder] | None = None


class AgentRegistry:
    """Look up registered names without scanning packages or loading drivers."""

    def __init__(self, factories: Iterable[AgentFactory]) -> None:
        """Validate all canonical names and aliases before accepting requests."""
        self._entries: dict[str, AgentFactory] = {}
        for factory in factories:
            for name in (factory.name, *factory.aliases):
                if not name.strip() or name in self._entries:
                    raise ValueError(f"Empty or duplicate runtime: {name!r}")
                self._entries[name] = factory

    def describe(self) -> tuple[str, ...]:
        """List canonical names and aliases in manifest order."""
        return tuple(self._entries)

    def probe_local(self, name: str) -> bool | None:
        """Check local availability without a model call, or None when unreported."""
        probe = self._lookup(name).probe
        return probe() if probe else None

    def environment(self, name: str) -> ProviderEnvBuilder | None:
        """Return the optional override, preserving the legacy unknown-name fallback."""
        entry = self._entries.get(name)
        return entry.environment() if entry and entry.environment else None

    def create(self, name: str, **kwargs: Any) -> Driver:
        """Forward construction parameters to the selected factory only."""
        return self._lookup(name).create(**kwargs)

    def _lookup(self, name: str) -> AgentFactory:
        """Report all supported runtime names on a failed lookup."""
        if name not in self._entries:
            raise ValueError(f"Unknown runtime: {name!r}. Supported: {', '.join(self.describe())}")
        return self._entries[name]
