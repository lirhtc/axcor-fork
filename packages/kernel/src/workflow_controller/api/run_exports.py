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

"""每个 RunAPI 独立管理后台导出及一次性下载。"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from workflow_controller.api.run_api import RunAPI

logger = logging.getLogger(__name__)
_EXPORT_TTL = 3600.0
_EXPORT_SWEEP_INTERVAL = 600.0


class _ExportCancelledError(Exception):
    """下一次进度回调时中断已取消的任务。"""


class ExportPendingError(Exception):
    """下载时产物尚未就绪。"""


class RunExports:
    """任务仅在本实例中可见，最后一个任务移除后停止定时回收。"""

    def __init__(self, run: RunAPI) -> None:
        self._run = run
        self._lock = threading.Lock()
        self._tasks: dict[str, dict[str, Any]] = {}
        self._timer: threading.Timer | None = None
        self._generation = 0
        self._closed = False

    def _schedule(self) -> None:
        """持锁时至多安排一个回收任务。"""
        if self._tasks and self._timer is None:
            self._generation += 1
            self._timer = threading.Timer(_EXPORT_SWEEP_INTERVAL, self._sweep, (self._generation,))
            self._timer.daemon = True
            try:
                self._timer.start()
            except BaseException:
                self._timer = None
                raise

    def _pop_locked(self, key: str) -> str | None:
        """最后一个任务离开时停止本实例的定时器。"""
        task = self._tasks.pop(key)
        if not self._tasks and self._timer is not None:
            self._timer.cancel()
            self._timer = None
        return task["zip_path"]

    def _expire_locked(self) -> list[str | None]:
        """持锁确定归档归属，文件清理留到解锁后。"""
        now = time.monotonic()
        return [
            self._pop_locked(key)
            for key, task in list(self._tasks.items())
            if task["done_at"] is not None and now - task["done_at"] > _EXPORT_TTL
        ]

    def _sweep(self, generation: int) -> None:
        """取消时回调可能已开始等待锁，过期回调不得碰新任务。"""
        expired = []
        try:
            with self._lock:
                if self._timer is None or generation != self._generation:
                    return
                self._timer = None
                expired = self._expire_locked()
                self._schedule()
        finally:
            _remove_archives(expired)

    def close(self) -> None:
        """只撤销任务，不等待后台线程；迟到的结果由工作线程清理。"""
        with self._lock:
            self._closed = True
            pending = [self._pop_locked(key) for key in list(self._tasks)]
        _remove_archives(pending)

    async def start(self, run_id: str) -> str:
        """先检查 Run 是否存在及其类型，后台执行仍走 RunAPI 的导出守卫。"""
        from workflow_controller.api.run_api import RunApiExportRefusedError

        run = await self._run.get_run(run_id)
        refusal = self._run.export_refusal_reason(run)
        if refusal is not None:
            raise RunApiExportRefusedError(refusal)
        key = uuid.uuid4().hex
        task = dict(
            run_id=run_id,
            status="running",
            done=0,
            total=0,
            error=None,
            result=None,
            zip_path=None,
            done_at=None,
        )
        expired = []
        try:
            with self._lock:
                if self._closed:
                    raise RunApiExportRefusedError("宿主已关停")
                expired = self._expire_locked()
                self._tasks[key] = task
                try:
                    self._schedule()
                    threading.Thread(target=self._execute, args=(key, run_id), daemon=True).start()
                except BaseException:
                    self._pop_locked(key)
                    raise
        finally:
            _remove_archives(expired)
        return key

    def _find(self, run_id: str, key: str, missing: str) -> dict[str, Any]:
        """只接受当前宿主且属于指定 Run 的任务。"""
        task = self._tasks.get(key)
        if task is None:
            raise LookupError(missing)
        if task["run_id"] != run_id:
            raise LookupError("导出任务不属于该 run")
        return task

    def progress(self, run_id: str, key: str) -> dict[str, Any]:
        """持锁复制进度快照。"""
        with self._lock:
            task = self._find(run_id, key, "导出任务不存在：可能已被回收或取消")
            return {k: task[k] for k in ("status", "done", "total", "error")}

    def cancel(self, run_id: str, key: str) -> None:
        """取消单个导出任务。"""
        with self._lock:
            self._find(run_id, key, "导出任务不存在：可能已完成或被回收")
            path = self._pop_locked(key)
        _remove_archives([path])

    def take(self, run_id: str, key: str) -> tuple[str, dict[str, Any]]:
        """成功领取后由下载方负责清理。"""
        with self._lock:
            task = self._find(run_id, key, "导出任务不存在：可能已被回收或取消")
            if task["status"] != "done" or not task["zip_path"]:
                raise ExportPendingError("导出尚未就绪，请等待完成或稍后重试")
            self._pop_locked(key)
            return task["zip_path"], task["result"] or {}

    def _execute(self, task_id: str, run_id: str) -> None:
        """后台线程跑导出；progress_cb 逐会话上报进度，cancel 中断。"""
        loop = asyncio.new_event_loop()
        try:

            def cb(done: int, total: int) -> None:
                """协作式取消和进度回报共用检查点。"""
                with self._lock:
                    t = self._tasks.get(task_id)
                    if t is None:
                        raise _ExportCancelledError()
                    t["done"] = done
                    t["total"] = total

            result = loop.run_until_complete(
                self._run.export_run(
                    run_id,
                    archive=True,
                    progress_cb=cb,
                    archive_name=f"{run_id}-bundle-{task_id}.zip",
                )
            )
            with self._lock:
                t = self._tasks.get(task_id)
                if t is not None:
                    t.update(
                        {
                            "status": "done",
                            "result": result,
                            "zip_path": result.get("archive"),
                            "done_at": time.monotonic(),
                        }
                    )
                    return
            # 已取消：回收本次产物
            _remove_archives([result.get("archive")])
        except _ExportCancelledError:
            # 只有任务已被移除时进度回调才会抛此异常。
            return
        except Exception as exc:
            logger.exception("run %s export failed", run_id)
            with self._lock:
                t = self._tasks.get(task_id)
                if t is not None:
                    t.update(
                        {
                            "status": "error",
                            "error": f"{type(exc).__name__}: {exc}",
                            "done_at": time.monotonic(),
                        }
                    )
        finally:
            loop.close()


def _remove_archives(paths: list[str | None]) -> None:
    """只清理每个任务的唯一归档，单个路径失败不影响其他任务。"""
    for path in paths:
        if path:
            try:
                Path(path).unlink(missing_ok=True)
            except OSError:
                logger.exception("Failed to remove export %s", path)
