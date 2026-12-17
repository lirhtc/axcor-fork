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

"""冻结包应跨重开保留，候选包只有提升之后才生效。"""

from pathlib import Path

import pytest

from workflow_controller.core.program_packager import ProgramPackager
from workflow_controller.core.program_store import FileProgramStore


def test_reload_only_promotes_validated_definition(tmp_path: Path) -> None:
    source = tmp_path / "source" / "main.yaml"
    source.parent.mkdir()
    source.write_text("P1")
    store = FileProgramStore(tmp_path.joinpath, ProgramPackager())
    entry = store.save("R7", source)
    source.write_text("P2")
    reopened = FileProgramStore(tmp_path.joinpath, ProgramPackager())
    assert reopened.load("R7").read_text() == "P1"
    candidate, marker = reopened.stage("R7", source)
    assert candidate.read_text() == "P2"
    assert reopened.load("R7") == entry
    reopened.promote("R7", marker)
    assert reopened.load("R7") == candidate
    candidate.unlink()
    with pytest.raises(FileNotFoundError, match="R7"):
        reopened.load("R7")
