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

"""run 导出路由面：错误码映射、后台任务登记与进度/取消/下载约定。"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from fastapi import HTTPException

if TYPE_CHECKING:
    from pathlib import Path

from types import SimpleNamespace

from workflow_controller.api.http.routes.runs_routes import (
    export_cancel,
    export_download,
    export_progress,
    export_run,
)
from workflow_controller.api.run_api import RunAPI, RunApiNotFoundError
from workflow_controller.api.run_exports import RunExports
from workflow_controller.core.runs import RunKind, RunStatus


def _export_task_row(
    run_id: str, *, status: str, total: int, zip_path: str | None = None, result: Any = None
) -> dict[str, Any]:
    """异步导出任务注册表的最小行；total/zip_path/result 表差异。"""
    return {
        "run_id": run_id,
        "status": status,
        "done": 1,
        "total": total,
        "error": None,
        "result": result,
        "zip_path": zip_path,
        "done_at": None,
    }


def _make_export_zip(tmp_path: Path) -> tuple[Path, Path]:
    """export 目录下铺 zip 与同目录 keep 文件；返回 (zip, keep)。"""
    export_root = tmp_path / "export"
    zip_path = export_root / "r1-bundle.zip"
    zip_path.parent.mkdir(parents=True)
    zip_path.write_bytes(b"PK")
    keep = zip_path.parent / "keep.txt"
    keep.write_text("keep", encoding="utf-8")
    return zip_path, keep


async def test_export_endpoint_rejection_mapping() -> None:
    """路由面：404 不在账 / 409 形态拒绝（复用 core 拒绝策略而非字符串比对）。"""
    from unittest.mock import AsyncMock

    def _invoke(fake_api):
        fake_api.run.exports = RunExports(fake_api.run)
        request = SimpleNamespace(
            app=SimpleNamespace(state=SimpleNamespace(api=fake_api)),
        )
        return export_run(request, "r1")

    missing_api = SimpleNamespace(
        run=SimpleNamespace(
            get_run=AsyncMock(side_effect=RunApiNotFoundError("r1")),
        )
    )
    with pytest.raises(HTTPException) as ei:
        await _invoke(missing_api)
    assert ei.value.status_code == 404

    for kind, status in (
        (RunKind.IMPLICIT, RunStatus.COMPLETED),
        (RunKind.WORKFLOW, RunStatus.PENDING),
    ):
        refused_api = SimpleNamespace(
            run=SimpleNamespace(
                get_run=AsyncMock(return_value=SimpleNamespace(kind=kind, status=status)),
                export_refusal_reason=RunAPI.export_refusal_reason,
            )
        )
        with pytest.raises(HTTPException) as ei:
            await _invoke(refused_api)
        assert ei.value.status_code == 409


async def test_export_endpoint_starts_background_task(monkeypatch) -> None:
    """路由面：合法 run 返回 task_id 并登记异步任务（不触真实导出线程）。"""
    from unittest.mock import AsyncMock

    monkeypatch.setattr(RunExports, "_execute", lambda *a, **k: None)
    monkeypatch.setattr(RunExports, "_schedule", lambda self: None)
    ok_api = SimpleNamespace(
        run=SimpleNamespace(
            get_run=AsyncMock(
                return_value=SimpleNamespace(
                    kind=RunKind.WORKFLOW,
                    status=RunStatus.COMPLETED,
                )
            ),
            export_refusal_reason=RunAPI.export_refusal_reason,
        )
    )
    ok_api.run.exports = RunExports(ok_api.run)
    tasks = getattr(ok_api.run.exports, "_tasks")
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(api=ok_api)))
    try:
        resp = await export_run(request, "r1")
        assert "task_id" in resp
        with pytest.raises(LookupError):
            RunAPI(None).exports.progress("r1", resp["task_id"])
        assert tasks[resp["task_id"]]["run_id"] == "r1"
        assert tasks[resp["task_id"]]["status"] == "running"
    finally:
        tasks.clear()


async def test_export_progress_cancel_download_contract(tmp_path, monkeypatch) -> None:
    """异步导出子端点：404 未登记 / 409 未就绪 / 下载头与注册表回收 / 取消不误删目录。"""
    from fastapi.responses import FileResponse

    run = RunAPI(None)
    request = SimpleNamespace(
        app=SimpleNamespace(state=SimpleNamespace(api=SimpleNamespace(run=run)))
    )
    tasks = getattr(run.exports, "_tasks")

    with pytest.raises(HTTPException) as ei:
        await export_progress(request, "r1", "missing")
    assert ei.value.status_code == 404
    with pytest.raises(HTTPException) as ei:
        await export_cancel(request, "r1", "missing")
    assert ei.value.status_code == 404
    with pytest.raises(HTTPException) as ei:
        await export_download(request, "r1", "missing")
    assert ei.value.status_code == 404

    tasks["t1"] = _export_task_row("r1", status="running", total=3)
    try:
        with pytest.raises(HTTPException) as ei:
            await export_download(request, "r1", "t1")
        assert ei.value.status_code == 409

        zip_path, keep = _make_export_zip(tmp_path)

        tasks["t1"]["status"] = "done"
        tasks["t1"]["zip_path"] = str(zip_path)
        tasks["t1"]["result"] = {"members": 7, "relations": 3, "sessions": 2}

        resp = await export_download(request, "r1", "t1")
        assert isinstance(resp, FileResponse)
        assert resp.headers["X-Export-Members"] == "7"
        assert resp.headers["X-Export-Relations"] == "3"
        assert resp.headers["X-Export-Sessions"] == "2"
        assert resp.headers["X-Export-Complete"] == "false"
        assert "t1" not in tasks  # 下载即回收注册表项
        # 单测不发送响应、BackgroundTask 不执行，生产路径下载后会删 zip；
        # 这里只断言不误删整个 export 目录（keep 仍保留）
        assert zip_path.is_file() and keep.is_file()

        # 取消已产出任务：只删 zip 文件，不动同目录其他文件
        tasks["t2"] = _export_task_row("r1", status="done", total=1, zip_path=str(zip_path))
        await export_cancel(request, "r1", "t2")
        assert not zip_path.is_file()
        assert keep.is_file()
    finally:
        tasks.clear()


@pytest.fixture
def manual_exports(monkeypatch):
    """按需触发真实 Timer 回调，工作线程由用例控制。"""
    import threading
    from unittest.mock import AsyncMock

    monkeypatch.setattr(threading.Timer, "start", lambda self: None)
    monkeypatch.setattr(RunExports, "_execute", lambda *args: None)
    run = RunAPI(None)
    run.get_run = AsyncMock(
        return_value=SimpleNamespace(kind=RunKind.WORKFLOW, status=RunStatus.COMPLETED)
    )
    try:
        yield run.exports
    finally:
        run.exports.close()


def fire(timer):
    """模拟取消前已进入、稍后才拿到锁的回调。"""
    timer.function(*timer.args, **timer.kwargs)


@pytest.mark.parametrize("action", ["take", "cancel", "close"])
async def test_last_export_releases_timer(manual_exports, tmp_path, action):
    """移除最后一项后迟到的回调既不能重排定时器，也不能回收已领取的 zip。"""
    exports = manual_exports
    key = await exports.start("r")
    timer = getattr(exports, "_timer")
    path, _ = _make_export_zip(tmp_path)
    getattr(exports, "_tasks")[key].update(status="done", zip_path=str(path))
    if action == "take":
        assert exports.take("r", key)[0] == str(path)
    elif action == "cancel":
        exports.cancel("r", key)
    else:
        exports.close()
    assert getattr(exports, "_timer") is None and timer.finished.is_set()
    if action != "close":
        await exports.start("r")
    current = getattr(exports, "_timer")
    fire(timer)
    assert getattr(exports, "_timer") is current
    assert path.exists() == (action == "take")


async def test_worker_start_failure_releases_timer(manual_exports, monkeypatch):
    """已创建定时器但工作线程启动失败时同步回滚。"""
    import threading

    timers = []

    def fail(thread):
        """记录失败时已登记的定时器。"""
        timers.append(getattr(manual_exports, "_timer"))
        raise RuntimeError("start failed")

    monkeypatch.setattr(threading.Thread, "start", fail)
    with pytest.raises(RuntimeError, match="start failed"):
        await manual_exports.start("r")
    assert not getattr(manual_exports, "_tasks")
    assert getattr(manual_exports, "_timer") is None and timers[0].finished.is_set()


@pytest.mark.parametrize("trigger", ["timer", "start"])
async def test_expiry_isolates_bad_archive(manual_exports, tmp_path, trigger):
    """坏路径不妨碍后续过期清理，两种触发方式共用规则。"""
    exports = manual_exports
    path, keep = _make_export_zip(tmp_path)
    tasks = getattr(exports, "_tasks")
    for archive in (path.parent, path):
        key = await exports.start("r")
        tasks[key].update(status="done", zip_path=str(archive))
    for task in tasks.values():
        task["done_at"] = -10000
    timer = getattr(exports, "_timer")
    if trigger == "timer":
        fire(timer)
        assert not tasks and getattr(exports, "_timer") is None
    else:
        key = await exports.start("r")
        assert list(tasks) == [key]
    assert not path.exists() and keep.exists()


async def test_live_export_shutdown_is_local(tmp_path):
    """一端关停不等线程，迟到归档回收，另一端仍可独立领取。"""
    import asyncio
    import threading
    from unittest.mock import AsyncMock

    entered = threading.Event()
    release = threading.Event()
    workers = []

    async def export(run_id, *, archive_name, **kwargs):
        """让首个工作线程在回调间等待关停。"""
        workers.append(threading.current_thread())
        if run_id == "left":
            entered.set()
            assert release.wait(5)
        path = tmp_path / archive_name
        path.write_bytes(b"PK")
        return {"archive": str(path)}

    left, right = RunAPI(None), RunAPI(None)
    for run in (left, right):
        run.get_run = AsyncMock(
            return_value=SimpleNamespace(kind=RunKind.WORKFLOW, status=RunStatus.COMPLETED)
        )
        run.export_run = export
    try:
        await left.exports.start("left")
        assert await asyncio.to_thread(entered.wait, 3)
        key = await right.exports.start("right")
        left_timer = getattr(left.exports, "_timer")
        right_timer = getattr(right.exports, "_timer")
        left.exports.close()
        assert left_timer.finished.is_set() and not right_timer.finished.is_set()
        release.set()
        async with asyncio.timeout(3):
            while right.exports.progress("right", key)["status"] == "running":
                await asyncio.sleep(0.01)
        right.exports.take("right", key)
        for thread in (left_timer, right_timer, *workers):
            await asyncio.to_thread(thread.join, 1)
            assert not thread.is_alive()
        assert [p.name for p in tmp_path.glob("*.zip")] == [f"right-bundle-{key}.zip"]
    finally:
        release.set()
        left.exports.close()
        right.exports.close()
