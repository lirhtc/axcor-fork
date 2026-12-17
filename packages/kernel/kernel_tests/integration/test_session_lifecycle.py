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

"""同一段单会话脚本，分别运行在标准库环境和实际宿主。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

from workflow_controller.kernel.core.session.manager import SessionManager
from workflow_controller.kernel.core.session.runtime import SessionRuntime, delete_session
from workflow_controller.kernel.core.session.state import SessionControl, SessionState
from workflow_controller.kernel.core.session.turn import Turn, Wake


class Script:
    """第一轮完成，后续各轮阻塞到控制方取消。"""

    def __init__(self):
        """同步点由执行器发出。"""
        self.started = asyncio.Queue()
        self.waiting = asyncio.Event()
        self.exits = []

    async def query(self, prompt, *, iteration, **kwargs):
        """两个调用方使用同一个可控执行器。"""
        self.started.put_nowait((iteration, prompt))
        try:
            if iteration > 1:
                await asyncio.Future()
            if False:
                yield
        finally:
            self.exits.append(iteration)


async def exercise(script, session, runtime, start, send, pause, resume, stop, delete, lookup):
    """两种装配下，输入沿用旧任务，暂停后恢复创建新任务。"""
    async with asyncio.timeout(5):
        sid = session.id
        await start()
        assert await script.started.get() == (1, "initial")
        await script.waiting.wait()
        first = runtime.tasks[sid]
        assert session.state is SessionState.RUNNING and not session.is_query_active
        await send("answer")
        iteration, prompt = await script.started.get()
        assert iteration == 2 and "answer" in prompt
        assert runtime.tasks[sid] is first and session.is_query_active
        assert await pause()
        assert first.done() and not runtime.running(sid)
        assert session.state is SessionState.IDLE and session.stop_reason == "user_pause"
        assert not session.is_query_active and script.exits == [1, 2]
        await resume()
        assert (await script.started.get())[0] == 3
        last = runtime.tasks[sid]
        assert last is not first and session.is_query_active
        await stop()
        assert session.state is SessionState.STOPPED and session.loop_status == "no"
        assert last.done() and not session.is_query_active
        assert script.exits == [1, 2, 3] and script.started.empty()
        assert not runtime.tasks and not runtime.loops
        assert lookup(sid) is session
        await delete()
        assert session.discarded and lookup(sid) is None
        assert not runtime.running(sid) and script.started.empty()


async def test_kernel_session():
    """最小应用只决定首轮结束后等人，其余轮等待外部控制。"""
    script = Script()
    session = SessionControl("worker")
    registry = SessionRuntime(lambda coro, name: asyncio.create_task(coro, name=name))
    lock = asyncio.Lock()
    write = SessionManager(lambda sid, text: session.inject_prompt(text), AsyncMock())

    class Manual:
        """调用方选择何时请求下一轮。"""

        def __init__(self):
            """每次激活独立分配控制信号。"""
            self.turn = Turn()
            self.stop = asyncio.Event()

        def request_stop(self):
            """控制方主动结束这次执行。"""
            self.stop.set()
            self.turn.cancel()

        async def run(self):
            """根据首轮结果等待输入，再把答复交给下一轮。"""
            text = "initial"
            interrupt = asyncio.Event()
            try:
                while not self.stop.is_set():
                    with self.turn.claim():
                        session.current_iteration += 1
                        result = await self.turn.execute(
                            session,
                            session.current_iteration,
                            lambda text=text: script.query(
                                text, iteration=session.current_iteration
                            ),
                            AsyncMock(),
                            interrupt=interrupt,
                            accept=lambda: True,
                        )
                        assert not result.interrupted and result.count == 0
                        script.waiting.set()
                        wake, text = await self.turn.wait(
                            self.stop, interrupt, session.await_manual_prompt
                        )
                        assert wake is Wake.READY
            except asyncio.CancelledError:
                if not self.stop.is_set():
                    raise

    async def activate(change):
        """在内存中装配内核，无事件服务、存储或模型。"""

        async def install(_):
            """在激活临界区内应用 play 或 resume。"""
            await change()
            return Manual()

        await registry.activate(
            session,
            lock,
            prepare=AsyncMock(),
            install=install,
            attach=AsyncMock(),
            close=AsyncMock(),
            release=AsyncMock(),
        )

    async def halt(change):
        """等待本轮资源关闭。"""
        return await registry.halt(session, change, lambda: registry.drain(session.id, 2))

    pool = {session.id: session}

    async def stop():
        """只有删除者把超时当作清理失败。"""
        drained = await halt(lambda: session.finish("user_stop", "stopped", None))
        registry.check_stop(session.id, drained)

    async def delete():
        """内存适配器移除池行，清理其他步骤由替身记录。"""
        await delete_session(
            session,
            ownership=registry.deletion(session.id),
            stop=stop,
            clean=lambda: None,
            remove=lambda: pool.pop(session.id),
            reclaim=AsyncMock(),
            notify=AsyncMock(),
            erase=lambda: None,
        )

    await exercise(
        script,
        session,
        registry,
        lambda: activate(session.play),
        lambda text: write.send(session.id, text),
        lambda: halt(lambda: session.suspend(None)),
        lambda: activate(session.resume),
        stop,
        delete,
        pool.get,
    )


async def test_host_session(tmp_path, monkeypatch):
    """真实 SessionAPI、池、循环、事件与数据库，只有驱动替换为脚本。"""
    from workflow_controller.api.session_api import SessionAPI
    from workflow_controller.config.settings import AppConfig, SessionConfig, SessionReviewerConfig
    from workflow_controller.core.orchestrator import Orchestrator

    script = Script()
    host = Orchestrator(
        AppConfig(
            project_dir=str(tmp_path), hook_server={"enabled": False}, reviewer={"enabled": False}
        )
    )
    api = SessionAPI(host)
    await host.start()
    try:
        session = await host.pool.create(
            SessionConfig(
                name="worker",
                cwd=str(tmp_path),
                initial_prompt="initial",
                reviewer=SessionReviewerConfig(enabled=False, mode="manual"),
            )
        )
        sid = session.id
        wait = session.await_manual_prompt

        async def waiting():
            """只观察进入等待，仍从原队列取消息。"""
            script.waiting.set()
            return await wait()

        async def send(text):
            """等待输入时不触发重新激活。"""
            assert await api.send_message(sid, text) is False

        monkeypatch.setattr(session, "await_manual_prompt", waiting)
        monkeypatch.setattr(session, "_create_driver_for_query", lambda _: script)
        monkeypatch.setattr(
            script, "prepare_model_and_env", lambda *_, **kw: ("", {}), raising=False
        )
        monkeypatch.setattr(script, "stop", AsyncMock(), raising=False)
        monkeypatch.setattr(script, "kill", AsyncMock(), raising=False)
        await exercise(
            script,
            session,
            host._runtime,
            lambda: host.play_session(sid),
            send,
            lambda: host.pause_session(sid),
            lambda: host.resume_session(sid),
            lambda: host.stop_session(sid),
            lambda: api.delete(sid),
            host.pool.get,
        )
        assert host.affiliation.resolve(sid) is None
        assert host.event_router.get_session_sync(sid) is None
        assert await host.event_router.get_events(sid) == []
        assert script.stop.await_count == script.kill.await_count == 2
    finally:
        await host.shutdown()


if __name__ == "__main__":
    asyncio.run(test_kernel_session())
