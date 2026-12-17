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

"""Resolve query identities and interpret provider-specific driver results."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

from workflow_controller.session.events import EventType

if TYPE_CHECKING:
    from workflow_controller.config.settings import SessionConfig
    from workflow_controller.driver.protocol import SubscriptionBinding
    from workflow_controller.session.events import Event


class ProviderModel(Protocol):
    """Model information needed from the configured provider."""

    @property
    def model(self) -> str | None:
        """Return the model set by this provider."""
        ...


class ProviderDirectory(Protocol):
    """The subset of provider selection needed during a query."""

    def get_provider_count(self) -> int:
        """Count available configured slots."""
        ...

    def get_provider(self, provider_index: int | None = None) -> ProviderModel:
        """Look up a selected slot."""
        ...

    def resolve_provider_binding(
        self, provider_index: int | None, *, recorded_home: str | None = None
    ) -> SubscriptionBinding | None:
        """Resolve a subscription directory when applicable."""
        ...

    def resolve_available_provider(
        self, provider_index: int, runtime: str | None = None, *, recorded_home: str | None = None
    ) -> int | None:
        """Resolve a compatible, usable slot."""
        ...


@dataclass
class QueryResult:
    """Track driver error details for exactly one query."""

    error: str = ""

    def observe(self, event: Event) -> str | None:
        """Interpret an event without changing what the caller receives."""
        if event.event_type == EventType.ERROR:
            self.error = str(event.data.get("error", ""))
        return event.data.get("reason")


class CodexSubscriptionResult(QueryResult):
    """Codex subscription streams may report a failed step before process exit."""

    def observe(self, event: Event) -> str | None:
        """A successful intervening step clears the previous error."""
        reason = super().observe(event)
        if event.event_type == EventType.STEP_FINISH and not event.data.get("is_error"):
            self.error = ""
        if reason == "proc_exit" and self.error:
            return "error"
        return reason


@dataclass(frozen=True)
class ProviderResolver:
    """Keep recorded identity checks and model selection behind the driver boundary."""

    config: SessionConfig
    directory: ProviderDirectory | None

    def worker_binding(
        self, runtime: str, *, native_session_id: str | None, fresh: bool
    ) -> SubscriptionBinding | None:
        """Admit a new or returning worker before probing its capabilities."""
        config = self.config
        slot = config.provider_index
        if slot is None and runtime == "codex_cli":
            raise ValueError(f"worker runtime {runtime} requires a provider")
        if self.directory is None:
            if not fresh and config.codex_subscription_home:
                raise ValueError("Codex subscription requires an auth rotator")
            return None
        if runtime != "codex_cli":
            return None
        if slot is None or not 0 <= slot < self.directory.get_provider_count():
            raise ValueError(f"invalid Codex provider index: {slot}")
        recorded = config.codex_subscription_home
        binding = self.directory.resolve_provider_binding(
            slot, recorded_home=None if fresh else recorded
        )
        if not fresh and (native_session_id or recorded):
            self._check_identity(binding)
        if binding is not None and str(binding.home) and config.cli_wrapper:
            raise ValueError("Codex ChatGPT subscription does not support CLI wrappers")
        return binding

    def query_binding(self) -> SubscriptionBinding | None:
        """Require the query to retain the identity recorded at worker activation."""
        slot = self.config.provider_index
        binding = None
        if self.directory is not None and slot is not None:
            binding = self.directory.resolve_provider_binding(
                slot, recorded_home=self.config.codex_subscription_home
            )
        self._check_identity(binding)
        return binding

    def _check_identity(self, binding: SubscriptionBinding | None) -> None:
        """Reject a changed authentication directory before driver construction."""
        home = str(binding.home) if binding is not None else None
        if home != self.config.codex_subscription_home:
            raise ValueError("Codex session belongs to a different authentication configuration")

    def apply(self, runtime: str) -> int | None:
        """Update provider and model together, returning the changed slot if any."""
        config = self.config
        if self.directory is None or config.provider_index is None:
            return None
        slot = self.directory.resolve_available_provider(
            config.provider_index,
            runtime=config.runtime,
            recorded_home=config.codex_subscription_home,
        )
        if slot is None:
            raise RuntimeError("No available provider for session")
        model = self.directory.get_provider(slot).model
        stale = not config.model_pinned and (
            (bool(model) and model != config.model)
            or (runtime == "codex_cli" and not model and bool(config.model))
        )
        if slot == config.provider_index and not stale:
            return None
        config.provider_index = slot
        if model:
            config.model = model
            config.model_pinned = False
        elif runtime == "codex_cli" and not config.model_pinned:
            config.model = ""
        return slot

    def result(self) -> QueryResult:
        """Choose the query-local adapter without loading the CLI."""
        return CodexSubscriptionResult() if self.config.codex_subscription_home else QueryResult()
