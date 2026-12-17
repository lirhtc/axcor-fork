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

"""run 归属——缓存、显式挂靠与隐式铸造。

每个 session 恰好属于一个 run（恒等式）。归属写点收敛为三段：
- 显式（config.run_id）：经激活后挂靠钩子在 _runtime_lock 临界区内落账；
- 谱系派生（handoff 接续等）：派生写点把父归属透传进 config.run_id，
  走显式段入同一 run；
- 其余：session 创建入口铸隐式 run（kind=implicit，状态=成员投影）。

归属缓存（session→(run_id, context)）是事件打戳的唯一入口；重启经
run_sessions（权威）与 sessions.config_json（旁证）双源重建，冲突以
run_sessions 为准。
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from workflow_controller.core.runs import RunKind, RunNotFoundError
from workflow_controller.kernel.core.affiliation import AffiliationIndex
from workflow_controller.kernel.core.affiliation import (
    SessionRunAffiliation as SessionRunAffiliation,
)

if TYPE_CHECKING:
    from workflow_controller.config.settings import SessionConfig
    from workflow_controller.session.manager import SessionPool
    from workflow_controller.session.session import Session

logger = logging.getLogger(__name__)


class SessionRunAffiliationService(AffiliationIndex):
    """宿主根据会话配置和 Run 类型决定何时创建与修复归属。"""

    async def on_session_created(
        self,
        session: Session,
        config: SessionConfig,
        *,
        roster: dict | None = None,
    ) -> bool:
        """session 创建入口的隐式铸造三段规则。

        显式段（config.run_id 在）留给激活后挂靠钩子——激活失败半截不进
        账面，sessions 表行由 pool 独立写（返回 False）；谱系段（handoff 接续等派生）
        由派生写点把父归属透传进 config.run_id，同样走显式段；其余在此铸
        隐式 run 并回写归属，sessions 表行随 mint 同事务落账（返回 True）。
        名册 config_json 的 run_id 旁证由 mint 在事务内注入（首次落库即带归属）；
        回写让后续谱系派生看到归属。
        """
        if config.run_id is not None:
            return False
        run_id = await self.mint_for(
            session.id,
            role=config.role,
            label=config.name,
            created_at=session.created_at,
            roster=roster,
        )
        config.run_id = run_id
        return True

    async def recover_at_boot(self, pool: SessionPool) -> None:
        """boot 归属恢复：缓存双源重建 + 崩溃窗口补铸（sessions 表行在、归属缺）
        + 正向孤儿回收（归属行在、sessions 表行缺且属隐式 run）。

        名册为空不触账面（懒建不落盘）；组合根在 orch.start() 之后、run
        恢复之前排序调用——归属缓存须先于一切 session 活动就绪。
        """
        sessions = pool.list_sessions()
        if not sessions:
            return
        await self.rebuild()
        for session in sessions:
            current = self.resolve(session.id)
            if current is not None:
                # sessions 表 config_json 与账面冲突时以 run_sessions 为准
                if session.config.run_id != current.run_id:
                    session.config.run_id = current.run_id
                    await pool.persist(session)
                continue
            await self._backfill(pool, session)
        # 正向孤儿（mint 已提交、sessions 表写入未及的崩溃窗口遗留）按删除同款
        # 语义回收：隐式归属才 discard，显式 run 的成员行是调用方的记录
        roster = {s.id for s in sessions}
        for row in await self._run_store.list_run_affiliations():
            if row.session_id not in roster and (
                (await self._run_store.get(row.run_id)).kind == RunKind.IMPLICIT
            ):
                await self.discard(row.session_id)

    async def _backfill(self, pool: SessionPool, session: Session) -> None:
        """按三段规则幂等补铸：config.run_id 可用 → attach；否则铸隐式。"""
        run_id = session.config.run_id
        if run_id is not None:
            try:
                await self.attach(session.id, run_id, role=session.config.role)
                return
            except ValueError:
                # 已属其他 run：账面权威，跳过待人工裁定，强铸会撞 UNIQUE(session_id)
                logger.warning(
                    "补铸：session=%s 已属其他 run，跳过待人工裁定",
                    session.id,
                )
                return
            except RunNotFoundError:
                logger.warning(
                    "补铸：run_id=%s 不在账面（session=%s），改铸隐式 run",
                    run_id,
                    session.id,
                )
        session.config.run_id = await self.mint_for(
            session.id,
            role=session.config.role,
            label=session.name,
            created_at=session.created_at,
        )
        await pool.persist(session)
