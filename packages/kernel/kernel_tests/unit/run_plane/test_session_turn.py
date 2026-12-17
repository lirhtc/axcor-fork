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

"""单轮结果、重入与取消。"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import pytest

from workflow_controller.kernel.core.session.state import SessionControl
from workflow_controller.kernel.core.session.turn import Turn, TurnResult, Wake


@pytest.mark.parametrize("end", ["complete", "interrupt", "error", "cancel"])
async def test_single_turn_owns_stream_and_reports_once(end):
    """单次查询、失败与取消均关闭流并结算，不能在同一轮重发。"""
    session = SessionControl("s")
    turn = Turn()
    interrupt = asyncio.Event()
    emitted = []
    calls = []

    async def query():
        """可控事件流。"""
        calls.append("start")
        try:
            if end == "cancel":
                raise asyncio.CancelledError("query")
            if end == "interrupt":
                interrupt.set()
            yield 1
            if end == "error":
                raise ValueError("query")
            yield 2
        finally:
            calls.append("end")

    async def emit(value):
        """投递期间仍然持有本轮。"""
        with pytest.raises(RuntimeError, match="already running"), turn.claim():
            pass
        emitted.append(value)

    async def run():
        """每次调用都使用相同执行器。"""
        return await turn.execute(session, 1, query, emit, interrupt=interrupt, accept=lambda: True)

    with turn.claim():
        if end in ("error", "cancel"):
            with pytest.raises(
                ValueError if end == "error" else asyncio.CancelledError, match="query"
            ):
                await run()
        else:
            assert await run() == (TurnResult(1, True) if end == "interrupt" else TurnResult(2))
        with pytest.raises(RuntimeError, match="fresh claim"):
            await run()
    assert calls == ["start", "end"]
    assert emitted == {"complete": [1, 2], "interrupt": [], "error": [1], "cancel": []}[end]
    assert not session.is_query_active
    assert session.consume_resume_reprompt() is (end == "cancel")


@pytest.mark.parametrize("reason", ["stop", "interrupt", "notify_error", "cancel"])
async def test_turn_reaps_waiters_even_if_notification_fails(reason):
    """包括先创建输入等待者、再发问句事件的取消窗口。"""
    turn = Turn()
    entered, closed, stop, interrupt = (asyncio.Event() for _ in range(4))

    async def wait():
        """阻塞直到被取消。"""
        try:
            entered.set()
            await asyncio.Future()
        finally:
            closed.set()

    async def notify():
        """模拟总线等待、报错及同时命中多个信号。"""
        await entered.wait()
        if reason == "notify_error":
            raise ValueError("notify")
        if reason == "cancel":
            await asyncio.Future()
        interrupt.set()
        if reason == "stop":
            stop.set()

    async def run():
        """持有一轮直到等待结束。"""
        with turn.claim():
            return await turn.wait(stop, interrupt, wait, notify=notify)

    async with asyncio.timeout(3):
        task = asyncio.create_task(run())
        await entered.wait()
        if reason == "cancel":
            assert turn.cancel() is task
            with pytest.raises(asyncio.CancelledError):
                await task
        elif reason == "notify_error":
            with pytest.raises(ValueError, match="notify"):
                await task
        else:
            assert await task == (Wake.STOP if reason == "stop" else Wake.INTERRUPT, None)
        assert closed.is_set() and turn.cancel() is None
        with turn.claim():
            assert await turn.wait(
                asyncio.Event(), asyncio.Event(), AsyncMock(return_value="go")
            ) == (Wake.READY, "go")
