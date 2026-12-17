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

"""Read a saved native conversation with no dependency on live sessions or drivers."""

from __future__ import annotations

import gzip
import json
import shutil
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from workflow_controller.transcript.claude_jsonl_out import (
    read_opencode_lines,
    write_opencode_session,
    write_opencode_subagents,
)
from workflow_controller.transcript.sources import (
    TranscriptSource,
    resolve_roster_source,
    resolve_transcript_source,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path


class UnsupportedTranscriptError(ValueError):
    """The configured runtime or encoding has no local reader."""


@dataclass(frozen=True)
class TranscriptReader:
    """Bind a native identifier to one authorized local source."""

    native_id: str
    source: TranscriptSource

    @classmethod
    def from_context(
        cls,
        native_id: str,
        *,
        runtime: str,
        cwd: str,
        env: Mapping[str, str] | None = None,
        scan_user_homes: bool = False,
        codex_subscription_home: str | None = None,
        cli_wrapper: str = "",
    ) -> TranscriptReader:
        """Apply the same location rules as the session API."""
        source = resolve_transcript_source(
            native_id,
            runtime=runtime,
            cwd=cwd,
            env=env,
            scan_user_homes=scan_user_homes,
            codex_subscription_home=codex_subscription_home,
            cli_wrapper=cli_wrapper,
        )
        if source is None:
            raise UnsupportedTranscriptError(f"No transcript source for runtime {runtime}")
        return cls(native_id, source)

    @classmethod
    def from_roster(
        cls, row: Mapping[str, Any], default_runtime: str = "", *, scan_user_homes: bool = False
    ) -> TranscriptReader | None:
        """Retain the export path's existing defaults for older persisted rows."""
        source = resolve_roster_source(row, default_runtime, scan_user_homes=scan_user_homes)
        return cls(row["native_session_id"], source) if source is not None else None

    def locate(self) -> TranscriptSource:
        """Distinguish an absent native file from a runtime with no reader."""
        if not self.source.path.is_file():
            raise FileNotFoundError(f"Transcript file not found for session {self.native_id}")
        return self.source

    def records(self) -> list[dict[str, Any]]:
        """Read records in export order, allowing filesystem access errors to propagate."""
        source = self.locate()
        if source.kind == "opencode-db":
            return read_opencode_lines(source.path, self.native_id)
        if source.kind not in {"claude-jsonl", "codex-jsonl"} or source.path.suffix == ".7z":
            raise UnsupportedTranscriptError(f"Unsupported transcript encoding: {source.kind}")
        opener = gzip.open if source.path.suffix == ".gz" else open
        with opener(source.path, "rt", encoding="utf-8") as stream:
            return [json.loads(line) for line in stream if line.strip()]

    def export(self, destination: Path) -> bool:
        """Copy native bytes or write the existing OpenCode conversion."""
        if self.source.kind == "opencode-db":
            return write_opencode_session(self.source.path, self.native_id, destination)
        if self.source.kind not in {"claude-jsonl", "codex-jsonl"}:
            raise UnsupportedTranscriptError(self.source.kind)
        if not self.source.path.is_file():
            return False
        shutil.copyfile(self.source.path, destination)
        return True

    def export_subagents(self, unit_dir: Path) -> None:
        """Include OpenCode children after the caller has created the main unit."""
        if self.source.kind == "opencode-db":
            write_opencode_subagents(self.source.path, self.native_id, unit_dir)
