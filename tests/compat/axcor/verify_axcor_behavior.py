"""Axcor 0fc47e3 的离线行为基线。用已安装开发依赖的 Python 3.12+ 执行。

    python3.12 verify_axcor_behavior.py /path/to/axcor

从指定的可信源码树导入，事件使用临时 SQLite。Run 协调器与模型由替身代替，
仅验证兼容入口和可观测时序，不能替代真实调度、插件和 HTTP 集成测试。
任何检查失败或超时均返回非零退出码。
"""

import argparse
import asyncio
import os
import sys
from contextlib import chdir
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch


async def events():
    """独立读连接验证先提交，再拦截、等待指定观察者，最后异步广播。"""
    from workflow_controller.api.event_api import EventAPI
    from workflow_controller.event.event_bus import EventBus, InterceptResult
    from workflow_controller.event.type_registry import EventTypeRegistry
    from workflow_controller.session.events import Event
    from workflow_controller.store.event_router import EventStoreRouter

    bus = EventBus(EventStoreRouter(Path.cwd()), EventTypeRegistry())
    reader = EventAPI(EventStoreRouter(Path.cwd()))
    cursor = reader.snapshot_cursor()
    order = []
    entered, release, seen, finish = (asyncio.Event() for _ in range(4))
    verdict = InterceptResult(action="block", feedback="retry")

    async def intercept(event):
        """通过同步页面查询确认数据库已提交。"""
        _, page = reader.get_since_cursor(cursor, session_id="S")
        order.append(("stored", [row.iteration for row in page]))
        return verdict

    async def inline(event):
        """保持 emit 未完成，直至调用方明确放行。"""
        order.append("inline")
        entered.set()
        await release.wait()
        order.append("released")

    async def wildcard(event):
        """全局等待型观察者晚于按类型订阅者。"""
        order.append("wildcard")

    async def background(event):
        """普通订阅者等待时，不得推迟 emit 的返回。"""
        order.append("background")
        seen.set()
        await finish.wait()

    bus.intercept("stop_requested", intercept)
    bus.observe_all_awaited(wildcard)
    bus.observe_awaited("stop_requested", inline)
    bus.observe("stop_requested", background)
    bus.start()
    try:
        task = asyncio.create_task(bus.emit(Event.create("S", 1, "stop_requested")))
        await entered.wait()
        assert not task.done(), "emit 提前返回"
        assert order == [("stored", [1]), "inline"], order
        release.set()
        result = await task
        assert result == verdict, result
        await seen.wait()
        assert order == [("stored", [1]), "inline", "released", "wildcard", "background"], order
        finish.set()

        cursor, page = reader.get_since_cursor(cursor, session_id="S")
        assert [(e.event_type, e.iteration) for e in page] == [("stop_requested", 1)]
        assert reader.get_since_cursor(cursor, session_id="S") == (cursor, [])
        entered.clear()
        release.clear()
        task = asyncio.create_task(bus.emit(Event.create("S", 2, "stop_requested")))
        await entered.wait()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("等待型观察者吞掉了取消信号")
        assert order[-2:] == [("stored", [2]), "inline"], order
        _, page = reader.get_since_cursor(cursor, session_id="S")
        assert [e.iteration for e in page] == [2], "取消不应删除已提交的事实"
    finally:
        release.set()
        finish.set()
        await bus.stop()


async def runs():
    """冻结旧调用方的异步返回值、参数透传和异常类型。"""
    from workflow_controller.api.run_api import RunAPI, RunApiNotFoundError
    from workflow_controller.core.runs import RunNotFoundError, RunRecord

    record = RunRecord("R", "demo", "fake@1")
    calls = []

    class Coordinator:
        """只模拟下游返回值，不要求外部兼容层使用特定的参数传递写法。"""

        async def resume_run(self, run_id, payload=None):
            """记录可见的输入及缺失目标。"""
            calls.append((run_id, payload))
            if run_id == "missing":
                raise RunNotFoundError(run_id)
            return record

        async def send_run_session(self, run_id, session_id, prompt, *, allow_resume=True):
            """模拟消息已接收但未触发恢复。"""
            calls.append((run_id, session_id, prompt, allow_resume))
            return False

    api = RunAPI(Coordinator())
    result = await api.resume("R", payload={"answer": "B"})
    assert isinstance(result, RunRecord) and result == record, result
    assert calls == [("R", {"answer": "B"})], calls
    try:
        await api.resume("missing")
    except RunApiNotFoundError:
        pass
    else:
        raise AssertionError("未知 Run 未映射到旧 API 的异常")
    assert await api.send_session("R", "S", "message", allow_resume=False) is False
    assert calls[1:] == [("missing", None), ("R", "S", "message", False)], calls


async def driver():
    """旧式 Driver 可直接 async for，准备失败有尾事件且不调用模型。"""
    from workflow_controller.driver.hooks import DriverHooks
    from workflow_controller.driver.protocol import Driver, SubscriptionBinding
    from workflow_controller.session.events import Event, EventType

    calls = []

    class OfflineDriver(Driver):
        """只生成本地测试事件，不启动 SDK 或 CLI。"""

        @property
        def is_running(self):
            """不持有后台进程。"""
            return False

        async def stop(self):
            """无需清理进程。"""

        async def query(self, prompt, *, hooks=None, session_id="", iteration=1, **kwargs):
            """通过原有回调参数发出通知。"""
            calls.append(prompt)
            await hooks.on_stop(session_id, {"last_assistant_message": prompt})
            yield Event.create(session_id, iteration, EventType.ITERATION_END)

    adapter = OfflineDriver()
    hooks = DriverHooks(session_id="S", on_stop=AsyncMock(return_value=None))
    stream = adapter.prepare_and_query("ok", session_id="S", iteration=2, hooks=hooks)
    assert [(e.event_type, e.iteration) async for e in stream] == [(EventType.ITERATION_END, 2)]
    hooks.on_stop.assert_awaited_once_with("S", {"last_assistant_message": "ok"})
    stream = adapter.prepare_and_query("invalid", provider_binding=SubscriptionBinding(Path.cwd()))
    assert [e.event_type async for e in stream] == [EventType.ERROR, EventType.ITERATION_END]
    assert calls == ["ok"], calls


async def check():
    """逐项运行，屏障未释放时以超时报告失败。"""
    for probe in (events, runs, driver):
        print("CHECK", probe.__name__, flush=True)
        async with asyncio.timeout(10):
            await probe()
        print("PASS", probe.__name__)


def main():
    """隔离工作目录并限定 Axcor 导入来源。"""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    root = parser.parse_args().source.resolve()
    src = root / "packages/kernel/src"
    if not __debug__:
        parser.error("请关闭 Python 断言优化")
    if not (src / "workflow_controller").is_dir():
        parser.error("需指定包含 packages/kernel/src/workflow_controller 的源码根目录")
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(src))
    with (
        TemporaryDirectory(prefix="axcor-behavior-") as tmp,
        chdir(tmp),
        patch.dict(os.environ, HOME=tmp),
    ):
        asyncio.run(check())
        for name, mod in sys.modules.copy().items():
            path = getattr(mod, "__file__", None)
            if name.startswith("workflow_controller.") and path:
                assert Path(path).resolve().is_relative_to(root), f"混入其他版本的模块 {path}"


if __name__ == "__main__":
    main()
