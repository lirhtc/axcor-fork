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

"""通过 Run 标识管理工作流冻结包，保留已有目录布局。"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Callable

    from workflow_controller.core.program_packager import ProgramPackager

_FROZEN_ENTRY_MARKER = ".workflow-controller-entry"


class ProgramStore(Protocol):
    """保存定义、读取当前包、暂存及提升已校验的候选包。"""

    def save(self, run_id: str, program: Path) -> Path: ...
    def load(self, run_id: str) -> Path: ...
    def stage(self, run_id: str, program: Path) -> tuple[Path, str]: ...
    def promote(self, run_id: str, marker_value: str) -> None: ...


class FileProgramStore:
    def __init__(self, root: Callable[[str], Path], packager: ProgramPackager) -> None:
        self._root = root
        self._packager = packager

    def save(self, run_id: str, program: Path) -> Path:
        dest = self._root(run_id) / "program"
        dest.mkdir(parents=True, exist_ok=True)
        entry = self._packager.package(program, dest)
        (dest / _FROZEN_ENTRY_MARKER).write_text(f"{entry.name}\n", encoding="utf-8")
        return self.load(run_id)

    def stage(self, run_id: str, program: Path) -> tuple[Path, str]:
        program_dir = self._root(run_id) / "program"
        program_dir.mkdir(parents=True, exist_ok=True)
        staging = Path(tempfile.mkdtemp(prefix="reload-", dir=program_dir))
        entry = self._packager.package(program, staging)
        return entry, f"{staging.name}/{entry.name}"

    def promote(self, run_id: str, marker_value: str) -> None:
        program_dir = self._root(run_id) / "program"
        (program_dir / _FROZEN_ENTRY_MARKER).write_text(f"{marker_value}\n", encoding="utf-8")
        current_dir = marker_value.split("/", 1)[0]
        for stale in program_dir.glob("reload-*"):
            if stale.is_dir() and stale.name != current_dir:
                shutil.rmtree(stale, ignore_errors=True)

    def load(self, run_id: str) -> Path:
        program_dir = self._root(run_id) / "program"
        marker = program_dir / _FROZEN_ENTRY_MARKER
        if not marker.is_file():
            raise FileNotFoundError(f"run {run_id} 无驱动快照且 run 根无冻结程序清单（{marker}）")
        entry = program_dir / marker.read_text(encoding="utf-8").strip()
        if not entry.is_file():
            raise FileNotFoundError(f"run {run_id} 冻结程序清单指向的入口不在：{entry}")
        return entry
