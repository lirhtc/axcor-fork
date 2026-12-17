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

"""图工作流撤回的文件策略，无读写副作用。"""

from __future__ import annotations

from typing import TYPE_CHECKING

from workflow_controller.plugin._lineage import (
    first_publications,
    restore_version,
    select_retraction,
)

if TYPE_CHECKING:
    from workflow_controller.plugin._lineage import RetractionPlan
    from workflow_controller.plugin._workspace_versions import WorkspaceVersions


class GraphRollbackPlanner:
    """保留独立副本，撤回从受影响基线启动的写者。"""

    def __call__(
        self, facts: WorkspaceVersions, targets: tuple[tuple[str, str], ...]
    ) -> RetractionPlan:
        """先选择恢复点，再以首次发布作为判断其他副本是否受影响的依据。"""
        return select_retraction(
            facts,
            targets,
            restore=restore_version(facts, targets),
            pivots=first_publications(facts, targets),
        )
