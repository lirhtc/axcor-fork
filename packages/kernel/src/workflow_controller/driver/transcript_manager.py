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

"""根据一次会话绑定分发读取，执行驱动只在读取原生记录时加载。"""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING

from workflow_controller.driver.factory import get_driver_class
from workflow_controller.driver.transcript import resolve_transcript_source

if TYPE_CHECKING:
    from workflow_controller.driver.transcript import TranscriptSource
    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext


class TranscriptManager:
    """按绑定读取转录，cpx 捕获格式独立于实际执行驱动。"""

    @staticmethod
    def locate_source(ctx: TranscriptContext) -> TranscriptSource:
        """定位已登记会话的原生文件或 cpx 捕获，保留定位接口的报错。"""
        source = resolve_transcript_source(
            ctx.native_session_id,
            runtime=ctx.driver_id,
            cwd=ctx.cwd,
            env=ctx.env,
            scan_user_homes=ctx.scan_user_homes,
            codex_subscription_home=ctx.codex_subscription_home,
            cli_wrapper=ctx.cli_wrapper,
            source_path=ctx.source_path,
        )
        if source is None:
            raise ValueError(f"No transcript source for runtime {ctx.driver_id}")
        if not source.path.is_file():
            raise FileNotFoundError(
                f"Transcript file not found for session {ctx.native_session_id}"
            )
        return source

    @classmethod
    def read_session(cls, ctx: TranscriptContext) -> list[RawInteraction]:
        """读取一条绑定的主会话；cpx 缺失时不回退到另一份原生日志。"""
        if ctx.cli_wrapper == "cpx":
            from workflow_controller.driver.claude.transcript import read_session

            path = cls.locate_source(ctx).path
            return read_session(replace(ctx, source_path=path))
        return get_driver_class(ctx.driver_id).read_session(ctx)
