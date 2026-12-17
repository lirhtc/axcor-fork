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

"""应用与宿主之间一次性传递的只读工作区事实，不从插件 SDK 导出。"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Publication:
    """一次公共版本变更，包含实际合入前的版本。"""

    scope_id: str
    previous: str
    version: str


@dataclass(frozen=True)
class WriterVersion:
    """写者的创建基线、成果版本和可见的公共历史。"""

    scope_id: str
    epoch: int
    base: str | None
    source: str | None
    settled: bool
    visible: frozenset[str] | None
    empty: bool | None

    def includes(self, publication: str) -> bool | None:
        """基线缺失时，不能断定写者可以保留。"""
        return None if self.visible is None else publication in self.visible


@dataclass(frozen=True)
class WorkspaceVersions:
    """同一根代次和公共头下，按从早到晚排序的版本。"""

    request_id: str
    root_epoch: int
    head: str | None
    history: tuple[str, ...]
    publications: tuple[Publication, ...]
    writers: tuple[WriterVersion, ...]

    def matches(self, request_id: str, epoch: int, head: str | None) -> bool:
        """不同请求或不同版本不得复用旧结果。"""
        return (self.request_id, self.root_epoch, self.head) == (request_id, epoch, head)

    def writer(self, scope_id: str) -> WriterVersion | None:
        """取指定副本的出生信息，记录缺失时返回未知。"""
        return next((writer for writer in self.writers if writer.scope_id == scope_id), None)
