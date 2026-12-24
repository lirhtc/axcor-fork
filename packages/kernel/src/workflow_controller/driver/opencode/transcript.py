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

"""定位 OpenCode 转录库，按原生会话 ID 只读查询历史。"""

from __future__ import annotations

import json
import logging
import os
from contextlib import closing
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

    from workflow_controller.driver.transcript_types import RawInteraction, TranscriptContext

logger = logging.getLogger(__name__)


def _opencode_db_from_env(merged: Mapping[str, str]) -> Path | None:
    """环境变量 OPENCODE_DB_PATH/OPENCODE_DB 指定的数据库；未设或不存在返回 None。"""
    for key in ("OPENCODE_DB_PATH", "OPENCODE_DB"):
        env_value = merged.get(key)
        if env_value:
            path = Path(env_value)
            if path.exists():
                logger.debug("opencode 数据库来自环境变量 %s：%s", key, path)
                return path
    return None


def _opencode_db_from_global_config() -> Path | None:
    """全局配置 ~/.config/opencode/config.json 的 db_path；未配置或无效返回 None。"""
    global_config = Path.home() / ".config/opencode/config.json"
    if not global_config.exists():
        return None
    try:
        cfg = json.loads(global_config.read_text())
        if "db_path" in cfg:
            path = Path(cfg["db_path"]).expanduser()
            if path.exists():
                logger.debug("opencode 数据库来自全局配置：%s", path)
                return path
    except Exception as ex:
        logger.debug("读取 opencode 全局配置失败：%s", ex)
    return None


def _opencode_db_from_project_config(project_dir: str) -> Path | None:
    """项目配置 <project_dir>/.opencode/config.json 的 db_path（相对路径按项目目录解析）。"""
    project_config = Path(project_dir) / ".opencode/config.json"
    if not project_config.exists():
        return None
    try:
        cfg = json.loads(project_config.read_text())
        if "db_path" in cfg:
            path = Path(cfg["db_path"]).expanduser()
            if not path.is_absolute():
                path = (Path(project_dir) / path).resolve()
            if path.exists():
                logger.debug("opencode 数据库来自项目配置：%s", path)
                return path
    except Exception as ex:
        logger.debug("读取 opencode 项目配置失败：%s", ex)
    return None


def find_opencode_db(env: Mapping[str, str] | None = None) -> Path:
    """按优先级定位 OpenCode 数据库：环境变量 → 全局/项目配置 → XDG 数据目录。"""
    merged = {**os.environ, **(env or {})}

    env_db = _opencode_db_from_env(merged)
    if env_db is not None:
        return env_db

    global_db = _opencode_db_from_global_config()
    if global_db is not None:
        return global_db

    project_dir = merged.get("OPENCODE_PROJECT_DIR") or merged.get("PWD") or os.getcwd()
    project_db = _opencode_db_from_project_config(project_dir)
    if project_db is not None:
        return project_db

    xdg = merged.get("XDG_DATA_HOME")
    if xdg:
        path = Path(xdg) / "opencode/opencode.db"
        if path.exists():
            logger.debug("opencode 数据库来自 XDG_DATA_HOME：%s", path)
            return path

    default_path = Path.home() / ".local/share/opencode/opencode.db"
    logger.debug("opencode 数据库用默认路径：%s", default_path)
    return default_path


def read_session(ctx: TranscriptContext) -> list[RawInteraction]:
    """在同一只读快照中查询一次原生会话，文件或会话缺失时抛错。"""
    from workflow_controller.driver.opencode import db_reader

    path = ctx.source_path or find_opencode_db(ctx.env)
    if not path.is_file():
        raise FileNotFoundError(path)
    with closing(db_reader.open_ro(path)) as db:
        db.execute("BEGIN")
        return db_reader.read_session(db, ctx.native_session_id, require_session=True)
