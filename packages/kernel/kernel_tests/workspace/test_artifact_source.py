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

"""显式产物来源的代次、归属与释放。"""

from pathlib import Path
from unittest.mock import MagicMock

import pytest

from workflow_controller.core.workspace.manager import (
    CopyRef,
    PublicRef,
    WorkspaceManager,
    WorkspaceManagerError,
)
from workflow_controller.core.workspace.scope_tree import ScopeKind, ScopeTree


async def test_explicit_copy_never_changes_to_public(tmp_path: Path) -> None:
    copy = tmp_path / "copy"
    copy.mkdir()
    (tmp_path / "result").write_text("public")
    (copy / "result").write_text("private")
    tree = ScopeTree()
    await tree.create_root_scope(scope_id="root", workspace_ref=str(tmp_path))
    await tree.create_child_scope(
        scope_id="a",
        parent_scope_id="root",
        scope_kind=ScopeKind.MAIN_WRITER,
        integration_base_commit="v1",
        owner_ref="A",
    )
    await tree.activate_scope("a", workspace_ref=f"{copy}|branch", scope_base_commit="v1")
    manager = WorkspaceManager(
        scope_tree=tree,
        repository=MagicMock(),
        oplog=MagicMock(),
        manifest=MagicMock(),
        integration_coordinator=MagicMock(),
    )
    source = CopyRef("root", "a", 1)
    directory = await manager.artifact_directory(source, caller="A")
    assert (directory / "result").read_text() == "private"
    for bad, caller in [
        (CopyRef("wrong", "a", 1), "A"),
        (CopyRef("root", "a", 2), "A"),
        (source, "B"),
        (PublicRef("root", 2), "A"),
    ]:
        with pytest.raises(WorkspaceManagerError):
            await manager.artifact_directory(bad, caller=caller)
    await tree.abandon_scope("a", expected_scope_epoch=1)
    with pytest.raises(WorkspaceManagerError):
        await manager.artifact_directory(source, caller="A")
    public = await manager.artifact_directory(PublicRef("root", 1), caller="A")
    assert (public / "result").read_text() == "public"
