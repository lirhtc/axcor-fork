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

"""工作区文件的两个保存时机。"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class WorkspaceRevision:
    """某一代活动副本的文件检查点，独立于验收。"""

    scope_id: str
    scope_epoch: int
    commit: str
    branch: str

    def checkpoint_fields(self) -> tuple[str, str]:
        """旧检查点写入方仍接收文件版本和分支。"""
        return self.commit, self.branch


@dataclass(frozen=True)
class ChangeRef:
    """验收后封存的成果，只比较原始公共基线与最终副本版本。"""

    scope_id: str
    scope_epoch: int
    base_commit: str
    writer_head: str

    def log_fields(self) -> dict[str, str]:
        """保留恢复流程依赖的原日志字段。"""
        return {
            "scope_id": self.scope_id,
            "integration_base_commit": self.base_commit,
            "writer_head": self.writer_head,
        }
