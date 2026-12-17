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

"""进程组启动、排空、终止与退出通知。"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import itertools
import os
import signal
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping


class _ProcessHandle(Protocol):
    """进程句柄的消费面约定：组杀用 pid、收尾 await wait()、读 stdout 采集输出。"""

    pid: int
    stdout: asyncio.StreamReader | None

    def wait(self) -> Awaitable[int]:
        raise NotImplementedError


@dataclass
class _ProcEntry:
    """run 键进程注册表项（退出后保留 returncode 至 KillProcesses/清理）。"""

    proc: _ProcessHandle
    context: str | None = None
    returncode: int | None = None
    plane_killed: bool = False
    exit_sent: bool = False
    output_task: asyncio.Task[None] | None = None  # 输出采集任务（读 stdout 落库）


class ProcessManager[Capture, Output]:
    """管理每个 Run 的在途启动与进程组，输出和轨迹由宿主处理。"""

    def __init__(
        self,
        *,
        capture: Callable[[str, str, str, str | None], Awaitable[Capture]],
        spawn_failed: Callable[[str, str, str | None, Capture, Exception], Awaitable[None]],
        read_output: Callable[
            [str, str, str | None, asyncio.StreamReader | None, bool], Awaitable[Output]
        ],
        settle: Callable[[str, str, str | None, int, Capture, Output], Awaitable[None]],
        notify_exit: Callable[[str, str, str | None, int, bool], None],
        drain_timeout_s: float,
        kill_grace_s: float,
    ) -> None:
        self._capture = capture
        self._spawn_failed = spawn_failed
        self._read_output = read_output
        self._settle = settle
        self._notify_exit = notify_exit
        self._drain_timeout_s = drain_timeout_s
        self._kill_grace_s = kill_grace_s
        self._processes: dict[str, dict[str, _ProcEntry]] = {}
        self._spawn_tasks: dict[str, set[asyncio.Task[None]]] = {}
        self._proc_seq = itertools.count(1)

    def process_infos(self, run_id: str) -> list[tuple[str, str | None, int | None]]:
        """返回进程标识、上下文和退出码，已退出项保留至清理。"""
        return [
            (proc_id, entry.context, entry.returncode)
            for proc_id, entry in self._processes.get(run_id, {}).items()
        ]

    def start_process(
        self,
        run_id: str,
        cmd: str,
        cwd: str,
        *,
        env: Mapping[str, str] | None = None,
        context: str | None = None,
        stream: bool = True,
    ) -> str:
        """同步分配标识，在后台启动并登记进程。"""
        proc_id = f"p{next(self._proc_seq)}"
        task = asyncio.create_task(
            self._spawn_process(proc_id, run_id, cmd, cwd, env, context, stream),
            name=f"run-proc:{run_id}",
        )
        self._spawn_tasks.setdefault(run_id, set()).add(task)
        task.add_done_callback(functools.partial(self._drop_spawn, run_id))
        return proc_id

    def _drop_spawn(self, run_id: str, task: asyncio.Task[None]) -> None:
        """启动落定后移除在途任务，空集合随之回收。"""
        tasks = self._spawn_tasks[run_id]
        tasks.discard(task)
        if not tasks:
            del self._spawn_tasks[run_id]

    async def drain_process_spawns(self, run_id: str, timeout_s: float) -> None:
        """等待当前在途启动任务，超时不取消。"""
        pending = [task for task in self._spawn_tasks.get(run_id, ()) if not task.done()]
        if pending:
            await asyncio.wait(pending, timeout=timeout_s)

    @staticmethod
    def _signal_group(proc: _ProcessHandle, sig: int) -> None:
        """向进程组发信号（setsid 组 id = pid；已退出则容忍）。"""
        with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
            os.killpg(proc.pid, sig)

    async def kill_processes(self, run_id: str, context: str | None = None) -> None:
        """杀 run 键进程组（SIGTERM→宽限→SIGKILL，竞态容忍；幂等）。

        入口先排空在途受监督 spawn 任务：注册表项在 spawn 落定后才写入，
        不排空则「已派发未落定」的进程不在注册表、kill 静默漏杀成孤儿。
        受害者先记组杀标记，退出通知据此带 plane_killed（驱动区分组杀
        与外部信号死亡，不凭 rc 符号推断）。
        """
        await self.drain_process_spawns(run_id, self._drain_timeout_s)
        entries = self._processes.get(run_id)
        if not entries:
            return
        victims = [
            (proc_id, entry)
            for proc_id, entry in list(entries.items())
            if context is None or entry.context == context
        ]
        for _, entry in victims:
            # 已退出的残留条目不再打标记——其退出通知早已发出，打了无人消费
            if entry.returncode is None:
                entry.plane_killed = True
        for _, entry in victims:
            self._signal_group(entry.proc, signal.SIGTERM)
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                asyncio.gather(*(e.proc.wait() for _, e in victims), return_exceptions=True),
                timeout=self._kill_grace_s,
            )
        for _, entry in victims:
            self._signal_group(entry.proc, signal.SIGKILL)
        receipts = await asyncio.gather(
            *(e.proc.wait() for _, e in victims), return_exceptions=True
        )
        for (proc_id, entry), rc in zip(victims, receipts, strict=True):
            # 孙进程 setsid 逃逸组杀仍握 stdout 写端时读循环永不 EOF——
            # kill 回执直接发退出通知，驱动不被 stdout 排干门控（采集任务
            # 收尾经去重幂等跳过）
            if not isinstance(rc, BaseException):
                entry.returncode = rc
                self._notify_once(run_id, proc_id, entry, rc)
        for proc_id, _ in victims:
            entries.pop(proc_id, None)
        if not entries:
            self._processes.pop(run_id, None)

    async def _spawn_process(
        self,
        proc_id: str,
        run_id: str,
        cmd: str,
        cwd: str,
        env: Mapping[str, str] | None,
        context: str | None,
        stream: bool,
    ) -> None:
        """受监督 spawn 任务体：exec 落定即入注册表，输出采集转独立任务。"""
        capture = await self._capture(run_id, cmd, cwd, context)
        try:
            if cwd:
                # run 工作目录是 agent 产物的家：首次使用即建（含 parents），
                # bash 与后续成员不因目录缺席而失败
                Path(cwd).mkdir(parents=True, exist_ok=True)
            merged_env = dict(os.environ)
            merged_env.update(env or {})
            proc = await asyncio.create_subprocess_exec(
                "bash",
                "-c",
                cmd,
                cwd=cwd or None,
                env=merged_env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
            )
        except Exception as e:
            await self._spawn_failed(run_id, proc_id, context, capture, e)
            return
        entry = _ProcEntry(proc=proc, context=context)
        self._processes.setdefault(run_id, {})[proc_id] = entry
        entry.output_task = asyncio.create_task(
            self._collect_output(run_id, proc_id, entry, stream, capture),
            name=f"run-proc-out:{run_id}:{proc_id}",
        )

    async def _collect_output(
        self, run_id: str, proc_id: str, entry: _ProcEntry, stream: bool, capture: Capture
    ) -> None:
        """采集结束后结算一次，即使组杀已经先发退出通知。"""
        output = await self._read_output(run_id, proc_id, entry.context, entry.proc.stdout, stream)
        rc = await entry.proc.wait()
        entry.returncode = rc
        await self._settle(run_id, proc_id, entry.context, rc, capture, output)
        self._notify_once(run_id, proc_id, entry, rc)

    def _notify_once(self, run_id: str, proc_id: str, entry: _ProcEntry, rc: int) -> None:
        """组杀与采集共用同一表项，出表后的迟到回调也不能二次通知。"""
        if entry.exit_sent:
            return
        entry.exit_sent = True
        self._notify_exit(run_id, proc_id, entry.context, rc, entry.plane_killed)
