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

"""在隔离目录依次运行旧、新、旧三个宿主。"""

import asyncio
import inspect
import json
import os
import shutil
import signal
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import time
from collections import Counter
from contextlib import chdir, contextmanager, suppress
from dataclasses import asdict
from pathlib import Path
from unittest.mock import AsyncMock, patch

REPO = Path(__file__).resolve().parents[1]
SOURCES = ("packages/kernel/src", "packages/plugins/graph/src")
BASES = (
    "0fc47e3313748138327dae941fcfe1442d4f9302",
    "be3b11a5a4f04d7c26b48eb93e322e28066dc2da",
)
PROGRAM = """workflow: probe
work_dir: .
nodes:
  - id: seed
    task_type: bash
    command: echo once >> seed.log
    acceptance: {enabled: false}
  - id: member
    depends_on: [seed]
    task_type: agent
    acceptance: {enabled: true, type: script, script: test -f done}
"""


def check(condition, message):
    """优化模式下同样执行交接检查。"""
    if not condition:
        raise ValueError(message)


@contextmanager
def preserve_failure():
    """收尾失败时仍向外报告先前的错误或取消。"""
    cause = sys.exception()
    try:
        yield
    except BaseException as error:
        if cause is None:
            raise
        cause.add_note(f"清理失败 {error!r}")


def sources(tree):
    """拒绝命名空间中来自其他安装或工作树的模块。"""
    roots = [(tree / path).resolve() for path in SOURCES]
    loaded = {}
    for name, module in sys.modules.copy().items():
        if name == "workflow_controller" or name.startswith("workflow_controller."):
            path = getattr(module, "__file__", None)
            if path:
                actual = Path(path).resolve()
                check(any(actual.is_relative_to(root) for root in roots), f"来源错误 {actual}")
                loaded[name] = str(actual)
    check(
        all(any(Path(p).is_relative_to(root) for p in loaded.values()) for root in roots),
        "缺少源码",
    )
    return loaded


def public_surface(api):
    """列出交接双方可调用的方法、参数、异步形态和插件导出。"""
    from workflow_controller.plugin import sdk

    result = {"sdk": sorted(sdk.__all__)}
    for name in sdk.__all__:
        getattr(sdk, name)
    for group in (
        "session",
        "run",
        "event",
        "config",
        "pipeline",
        "auth",
        "usage",
        "watchdog",
        "plugin",
    ):
        cls = type(getattr(api, group))
        for name, method in inspect.getmembers(cls, inspect.isroutine):
            if not name.startswith("_"):
                result[f"{group}.{name}"] = [
                    str(inspect.signature(method)),
                    inspect.iscoroutinefunction(method),
                    inspect.isasyncgenfunction(method),
                ]
    return result


def journal(api, prior, *, recovering=False):
    """逐表验证旧前缀和游标续读，保存完整的小样本。"""
    result = {}
    for key, read in (
        ("session", api.event.get_since_cursor),
        ("run", api.event.get_run_events_since_cursor),
    ):
        cursor, rows = read("0")
        last, prefix = prior.get(key, ["0", []])
        end, delta = read(last)
        if key == "session":
            rows = [asdict(row) for row in rows]
            delta = [asdict(row) for row in delta]
        check(rows and rows == prefix + delta and end == cursor, f"{key} 历史或增量不一致")
        check(int(cursor) == int(last) + len(delta), f"{key} 游标与新增行数不符")
        check(read(cursor) == (cursor, []), f"{key} 重复读取")
        if recovering:
            check(not delta, f"{key} 恢复时发生写入")
        result[key] = [cursor, rows]
    check(
        sum(row["event_type"] == "process_exit" for row in result["run"][1]) == 1,
        "退出事件次数错误",
    )
    return result


async def host(root, stage):
    """单进程独占真实存储，只替换模型、网络监听和插件发现。"""
    from workflow_controller.api.core_api import boot
    from workflow_controller.config.settings import AppConfig
    from workflow_controller.hooks.server import HookServer
    from workflow_controller.plugin.base import PluginConfig
    from workflow_controller.plugin.registry import PluginRegistry
    from workflow_controller.plugin.run_driver import ProcessExit
    from workflow_controller.plugins.graph.driver.engine import GraphDriver
    from workflow_controller.plugins.graph.plugin import GRAPH_FORMAT, GraphPlugin
    from workflow_controller.session.session import Session

    tree = Path(os.environ["SOURCE_TREE"]).resolve()
    sources(tree)
    root = root.resolve()
    output = root.parent
    calls = []
    exits = []
    active = asyncio.Event()
    decide = GraphDriver.decide

    def observe(self, world, notifications):
        """核对进程回执未重送。"""
        exits.extend(n.returncode for n in notifications if isinstance(n, ProcessExit))
        return decide(self, world, notifications)

    async def query(self, prompt, iteration=1):
        """等待真实暂停取消查询。"""
        calls.append(self.id)
        active.set()
        try:
            await asyncio.Future()
            yield
        finally:
            active.clear()

    GraphDriver.decide = observe
    Session.query = query
    HookServer.start = AsyncMock()
    config = PluginConfig(name="graph", version="0.1.0", enabled=True)
    PluginRegistry.discover = lambda _: [(config, root / "graph.yaml", GraphPlugin)]
    prior = json.loads((output / f"{stage - 1}.json").read_text()) if stage else {}
    orch, api = await boot(
        AppConfig(
            project_dir=str(root), hook_server={"enabled": True}, reviewer={"enabled": False}
        ),
        root / "config.yaml",
        settings_dir=root,
    )

    async def verify(events, final):
        """暂停后和关停后都检查持久数据、驱动和实际副作用。"""
        check((await api.run.get_run(rid)).status == "paused", "Run 未暂停")
        check(orch.affiliation.resolve(sid).run_id == rid, "成员归属错误")
        members = await api.run.session_infos(rid)
        check([m["session_id"] for m in members] == [sid], f"成员变化 {members}")
        member = members[0]
        check(
            member["state"] == ("stopped" if final else "idle")
            and member["stop_reason"] == "user_pause"
            and not member["in_flight"],
            f"成员未排空 {member}",
        )
        check(calls == [sid] and not active.is_set(), "查询次数或取消错误")
        check(exits == ([] if stage else [0]), f"退出通知错误 {exits}")
        check((root / "work/seed.log").read_text() == "once\n", "进程副作用重复或缺失")
        driver = await api.run.driver_snapshot(rid)
        check(
            driver["state"]["nodes"]["member"]["workflow_controller_session_id"] == sid,
            "驱动成员不符",
        )
        for key, marker in (
            ("session", "log_query"),
            ("run", "graph_resumed" if stage else "graph_started"),
        ):
            start = len(prior[key][1]) if stage else 0
            added = events[key][1][start:]
            owner, expected = ("session_id", sid) if key == "session" else ("run_id", rid)
            check(all(row[owner] == expected for row in added), f"{key} 事件归属错误")
            kinds = [row["event_type"] for row in added]
            check(kinds.count(marker) == 1, f"{key} 本轮事件异常 {kinds}")
            if key == "session":
                check(
                    kinds.count("session_activated") == 1
                    and kinds.index(marker) < kinds.index("session_activated"),
                    f"激活顺序错误 {kinds}",
                )
            elif final:
                check(
                    kinds.count("graph_paused") == 1
                    and kinds.index(marker) < kinds.index("graph_paused"),
                    f"暂停顺序错误 {kinds}",
                )
            if final:
                # 两版关停均有额外 outcome，检查整轮事件，允许投影与状态通知交错。
                if key == "session":
                    counts = Counter(log_query=1, session_activated=1, session_outcome=3)
                    counts.update(
                        session_state_changed=3 if stage else 1, log_auto=0 if stage else 2
                    )
                else:
                    counts = Counter(graph_started=1, graph_paused=1, projection_updated=4)
                    if stage:
                        counts.update(graph_resumed=1, node_state=1, node_history=1)
                    else:
                        counts.update(process_exit=1, node_state=2, node_history=4)
                check(Counter(kinds) == counts, f"{key} 关停后事件异常 {kinds}")
        return driver, members

    try:
        try:
            surface = public_surface(api)
            if not stage:
                program = root / "workflow.yaml"
                program.write_text(PROGRAM)
                run = await api.run.start(
                    str(program), program, fmt=GRAPH_FORMAT, work_dir=str(root / "work")
                )
                rid = run.run_id
            else:
                before = prior["surface"]
                changes = sorted(
                    k for k in surface.keys() | before.keys() if surface.get(k) != before.get(k)
                )
                check(not changes, f"接口变化 {changes}")
                rid, sid = prior["rid"], prior["sid"]
                check((await api.run.get_run(rid)).status == "paused", "恢复时未暂停")
                check(orch.affiliation.resolve(sid).run_id == rid, "归属变化")
                check(await api.run.driver_snapshot(rid) == prior["driver"], "驱动快照变化")
                check(await api.run.session_infos(rid) == prior["members"], "成员快照变化")
                journal(api, prior, recovering=True)
                check(not calls, "提前执行查询")
                await api.run.resume(rid)
            await asyncio.wait_for(active.wait(), 15)
            (sid,) = calls
            check(sid == prior.get("sid", sid), "恢复了错误的成员")
            while True:
                driver = await api.run.driver_snapshot(rid)
                if (
                    driver
                    and driver["state"]["nodes"]["member"].get("workflow_controller_session_id")
                    == sid
                ):
                    break
                await asyncio.sleep(0.01)
            await api.run.pause(rid)
            events = journal(api, prior)
            _, paused = await verify(events, False)
            (output / f"{stage}.events").write_text(json.dumps(events))
        finally:
            with preserve_failure():
                await orch.shutdown()
        events = journal(api, events)
        driver, members = await verify(events, True)
        return dict(
            events,
            surface=surface,
            rid=rid,
            sid=sid,
            driver=driver,
            members=paused,
            closed_members=members,
            modules=sources(tree),
        )
    finally:
        with preserve_failure():
            orch.run_store.close()


class StageProcess(subprocess.Popen):
    """RunHost 的独立 bash 组不受阶段组信号影响，创建时通过私有描述符登记。"""

    def __init__(self, *args, **kwargs):
        """只登记本进程实际启动的独立组，不从现场文件读取待清理 PID。"""
        super().__init__(*args, **kwargs)
        fd = os.environ.get("GROUP_FD")
        if fd and (kwargs.get("start_new_session") or kwargs.get("process_group") == 0):
            os.write(int(fd), f"{self.pid}\n".encode())


def run_stage(stage):
    """子进程只写候选文件。"""
    root = Path(os.environ["STAGE_ROOT"]).resolve()
    check(stage in range(3), "无效阶段")
    check(
        not any((root / f"{stage}.{ext}").exists() for ext in ("pending", "json", "events")),
        "禁止重复运行阶段",
    )
    with chdir(root / "data"), patch.object(subprocess, "Popen", StageProcess):
        record = asyncio.run(asyncio.wait_for(host(root / "data", stage), 45))
    record.update(commit=os.environ["REVISION"], tree=os.environ["SOURCE_TREE"])
    with (root / f"{stage}.pending").open("x") as stream:
        json.dump(record, stream)


def prepare(base):
    """只从本仓库归档已提交源码，不加载工作树中的生产模块。"""
    root = Path(tempfile.mkdtemp(prefix="kernel-cutover-")).resolve()
    data = root / "data"
    (data / "work").mkdir(parents=True)
    env = dict(
        PATH=os.defpath,
        HOME=str(root),
        GIT_CONFIG_NOSYSTEM="1",
        GIT_AUTHOR_NAME="Test",
        GIT_COMMITTER_NAME="Test",
        GIT_AUTHOR_EMAIL="test@example.org",
        GIT_COMMITTER_EMAIL="test@example.org",
        STAGE_ROOT=str(root),
    )
    subprocess.run(["git", "init", "-q"], cwd=data / "work", env=env, check=True)
    head = subprocess.check_output(
        ["git", "rev-parse", "--verify", "HEAD^{commit}"], cwd=REPO, env=env, text=True
    ).strip()
    print(root, base, head, flush=True)
    for revision in dict.fromkeys((base, head)):
        with tempfile.TemporaryFile() as archive:
            subprocess.run(
                ["git", "archive", revision, *SOURCES],
                cwd=REPO,
                env=env,
                stdout=archive,
                check=True,
            )
            archive.seek(0)
            with tarfile.open(fileobj=archive) as source:
                source.extractall(root / revision, filter="data")
    return root, env, (base, head, base)


def stage_command(tree):
    """隔离解释器路径，显式加入两个发行包与当前环境的依赖。"""
    paths = [str(tree / path) for path in SOURCES]
    paths.extend(dict.fromkeys(sysconfig.get_path(k) for k in ("purelib", "platlib")))
    return [
        sys.executable,
        "-I",
        "-B",
        "-S",
        "-c",
        f"import sys, runpy; sys.path.extend({paths!r}); "
        f"runpy.run_path({str(Path(__file__).resolve())!r})['run_stage'](int(sys.argv[1]))",
    ]


def stage_groups(proc, registry):
    """阶段进程离开后仍能核对它创建的独立组。"""
    registry.seek(0)
    return {proc.pid, *(int(line) for line in registry)}


def stop_stage(proc, registry):
    """先停止新派发，再回收阶段组和已登记的独立组。"""
    with suppress(ProcessLookupError):
        os.killpg(proc.pid, signal.SIGKILL)
    proc.wait(timeout=5)
    groups = stage_groups(proc, registry)
    for group in groups - {proc.pid}:
        with suppress(ProcessLookupError):
            os.killpg(group, signal.SIGKILL)
    for group in groups:
        for _ in range(100):
            try:
                os.killpg(group, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        else:
            raise RuntimeError(f"进程组 {group} 未退出")


@contextmanager
def cancellation():
    """将等待期间收到的终止信号转为可清理的中断。"""

    def interrupt(signum, frame):
        """把终止转为与 Ctrl-C 相同的清理路径。"""
        raise KeyboardInterrupt(signum)

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def supervise(root, env, revision, stage, timeout=60):
    """独立限时，阶段退出且无残留后才发布交接记录。"""
    tree = root / revision
    command = [*stage_command(tree), str(stage)]
    start = time.monotonic()
    with (root / f"{stage}.log").open("x") as log, tempfile.TemporaryFile() as registry:
        print(revision, tree, file=log, flush=True)
        proc = subprocess.Popen(
            command,
            cwd=root / "data",
            env=dict(
                env, REVISION=revision, SOURCE_TREE=str(tree), GROUP_FD=str(registry.fileno())
            ),
            pass_fds=(registry.fileno(),),
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            with cancellation():
                status = proc.wait(timeout=timeout)
            print(stage, revision, f"{time.monotonic() - start:.3f}s exit={status}", flush=True)
            if status:
                raise subprocess.CalledProcessError(status, command)
            for group in stage_groups(proc, registry):
                with suppress(ProcessLookupError):
                    os.killpg(group, 0)
                    raise RuntimeError(f"阶段退出后进程组 {group} 仍存在")
        except BaseException:
            with preserve_failure():
                stop_stage(proc, registry)
            raise
    if not stage:
        shutil.copytree(root / "data", root / "original")
    pending = root / f"{stage}.pending"
    record = json.loads(pending.read_text())
    check(record["commit"] == revision and Path(record["tree"]) == tree, "版本凭据错误")
    pending.replace(root / f"{stage}.json")


def rehearse(base):
    """任一步失败立即停止，保留独立现场。"""
    root, env, versions = prepare(base)
    for stage, revision in enumerate(versions):
        supervise(root, env, revision, stage)


if __name__ == "__main__":
    for base in BASES:
        rehearse(base)
