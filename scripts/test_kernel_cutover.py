#!/usr/bin/env python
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

"""离线演练故障注入，需要完整历史。"""

import json
import os
import shutil
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pytest

from scripts import kernel_cutover as drill


@pytest.fixture(scope="module")
def original(tmp_path_factory):
    """从仓外启动一次真正旧版，后续每例只用独立副本。"""
    with pytest.MonkeyPatch.context() as patch:
        outside = tmp_path_factory.mktemp("outside")
        patch.chdir(outside)
        patch.setenv("GIT_DIR", str(outside))
        patch.setattr(drill.tempfile, "tempdir", str(outside))
        root, env, versions = drill.prepare(drill.BASES[0])
        drill.supervise(root, env, versions[0], 0)
        return root, env, versions[1]


@pytest.fixture
def stage(original, tmp_path):
    """候选包通过符号链接读取，现场与工作目录完全分开。"""
    root, env, head = original
    shutil.copytree(root / "original", tmp_path / "data")
    shutil.copy(root / "0.json", tmp_path)
    (tmp_path / head).symlink_to(root / head, target_is_directory=True)
    return tmp_path, dict(env, HOME=str(tmp_path), STAGE_ROOT=str(tmp_path)), head, 1


def inject(monkeypatch, code, optimized=False):
    """在隔离解释器装载实际演练模块前注入故障。"""
    command = drill.stage_command

    def changed(tree):
        """保留实际解释器和路径装配。"""
        args = command(tree)
        if optimized:
            args.insert(1, "-O")
        args[-1] = args[-1].replace("runpy.run_path(", "\n" + code + "\nrunpy.run_path(")
        return args

    monkeypatch.setattr(drill, "stage_command", changed)


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("prefix", "历史或增量"),
        ("extra", "恢复时发生写入"),
        ("seed", "进程副作用"),
        ("shutdown", "本轮事件异常"),
        ("exit", "退出通知错误"),
        ("late", "late failure"),
        ("mixed", "来源错误"),
        ("close", "清理失败"),
    ],
)
def test_reject_corruption(stage, monkeypatch, fault, reason):
    """损坏、重复投递和候选落盘后的非零退出均不可交接。"""
    root = stage[0]
    code = ""
    if fault in {"prefix", "extra"}:
        with sqlite3.connect(root / "data/.workflow-controller/events.db") as db:
            if fault == "prefix":
                db.execute("UPDATE events SET data='{}' WHERE id=1")
            else:
                db.execute(
                    "INSERT INTO run_events(run_id,timestamp,event_type,data) SELECT run_id,timestamp,'extra',data FROM run_events LIMIT 1"
                )
    if fault == "seed":
        (root / "data/work/seed.log").write_text("once\nonce\n")
    if fault == "shutdown":
        code = """
import sqlite3
from workflow_controller.core.orchestrator import Orchestrator
shutdown = Orchestrator.shutdown
async def extra(host):
    await shutdown(host)
    with sqlite3.connect('.workflow-controller/events.db') as db:
        db.execute("INSERT INTO events(uuid,session_id,iteration,timestamp,event_type,data) SELECT 'extra',session_id,iteration,timestamp,event_type,data FROM events WHERE event_type='log_query' LIMIT 1")
Orchestrator.shutdown = extra
"""
    if fault == "exit":
        code = """
from workflow_controller.plugin.run_driver import ProcessExit
from workflow_controller.api.run_api import RunAPI
resume = RunAPI.resume
from functools import wraps
@wraps(resume)
async def replay(api, rid):
    api._coord.notify_run(rid, ProcessExit(proc_id="again"))
    return await resume(api, rid)
RunAPI.resume = replay
"""
    if fault == "mixed":
        code = """
from types import SimpleNamespace
sys.modules["workflow_controller.stray"] = SimpleNamespace(__file__="outside.py")
"""
    if fault == "close":
        (root / "data/work/seed.log").write_text("twice")
        code = """
from workflow_controller.core.runs import RunStore
close = RunStore.close
def fail(store):
    close(store)
    raise RuntimeError("failed close")
RunStore.close = fail
"""
    if fault == "late":
        code = """
import atexit, os
def fail():
    print("late failure", flush=True)
    os._exit(17)
atexit.register(fail)
"""
    inject(monkeypatch, code, optimized=fault in {"seed", "prefix", "exit"})
    with pytest.raises(subprocess.CalledProcessError):
        drill.supervise(*stage)
    log = (root / "1.log").read_text()
    assert reason in log
    if fault == "close":
        assert "进程副作用" in log and "failed close" in log
    if fault == "late":
        assert (root / "1.pending").exists()
    assert not (root / "1.json").exists() and not (root / "2.log").exists()


def test_direct_stage(stage, monkeypatch):
    """从仓外直接调用优化解释器，成功也只能得到未发布的候选。"""
    root, env, revision, index = stage
    tree = root / revision
    args = drill.stage_command(tree)
    args.insert(1, "-O")
    monkeypatch.chdir(root)
    subprocess.run(
        [*args, str(index)], env=dict(env, SOURCE_TREE=str(tree), REVISION=revision), check=True
    )
    record = json.loads((root / "1.pending").read_text())
    assert record["commit"] == revision and not (root / "1.json").exists()
    assert all(path.startswith(str(tree.resolve()) + "/") for path in record["modules"].values())


def test_empty_delta(monkeypatch):
    """读到空增量时游标不得前进。"""

    def read(cursor):
        """构造只有游标变化的事件源。"""
        return "2", [object()] if cursor == "0" else []

    monkeypatch.setattr(drill, "asdict", lambda _: {"event_type": "log_query"})
    api = SimpleNamespace(
        event=SimpleNamespace(get_since_cursor=read, get_run_events_since_cursor=read)
    )
    with pytest.raises(ValueError, match="游标"):
        drill.journal(api, {"session": ["1", [{"event_type": "log_query"}]]})


@pytest.mark.parametrize(
    "failure", [subprocess.TimeoutExpired, KeyboardInterrupt, subprocess.CalledProcessError]
)
def test_stage_cleanup(stage, monkeypatch, failure):
    """强制关停卡死，回收本阶段附属组且不影响无关进程。"""
    root = stage[0]
    code = """
import os, subprocess, time
from pathlib import Path
from workflow_controller.core.orchestrator import Orchestrator
async def hang(host):
    child = subprocess.Popen(['sleep','60'],start_new_session=True)
    Path('../pids').write_text(f'{os.getpid()} {child.pid}')
    time.sleep(60)
Orchestrator.shutdown = hang
"""
    if failure is subprocess.CalledProcessError:
        code = code.replace("time.sleep(60)", "os._exit(19)")
    inject(monkeypatch, code)
    if failure is KeyboardInterrupt:
        wait = subprocess.Popen.wait

        def cancel(proc, timeout=None):
            """只在阶段进程已启动附属组时打断首次等待。"""
            if timeout == 10:
                for _ in range(100):
                    if (root / "pids").exists():
                        raise KeyboardInterrupt
                    drill.time.sleep(0.05)
            return wait(proc, timeout)

        monkeypatch.setattr(subprocess.Popen, "wait", cancel)
    other = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        with pytest.raises(failure):
            drill.supervise(*stage, timeout=3 if failure is subprocess.TimeoutExpired else 10)
        assert other.poll() is None and not (root / "1.json").exists()
        for pid in (root / "pids").read_text().split():
            with pytest.raises(ProcessLookupError):
                os.kill(int(pid), 0)
    finally:
        other.kill()
        other.wait()
