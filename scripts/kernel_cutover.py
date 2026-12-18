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
import subprocess
import sys
import sysconfig
import tarfile
import tempfile
import time
from dataclasses import asdict
from pathlib import Path
from unittest.mock import AsyncMock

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


def journal(api, prior):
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
        assert rows and rows == prefix + delta and end == cursor
        assert read(cursor) == (cursor, [])
        result[key] = [cursor, rows]
    assert sum(row["event_type"] == "process_exit" for row in result["run"][1]) == 1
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

    for cls, package in ((Session, "kernel"), (GraphDriver, "plugins/graph")):
        expected = Path(os.environ["SOURCE_TREE"]) / "packages" / package / "src"
        assert Path(inspect.getfile(cls)).resolve().is_relative_to(expected)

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
    prior = json.loads(Path(f"../{stage - 1}.json").read_text()) if stage else {}
    orch, api = await boot(
        AppConfig(
            project_dir=str(root), hook_server={"enabled": True}, reviewer={"enabled": False}
        ),
        root / "config.yaml",
        settings_dir=root,
    )
    try:
        surface = public_surface(api)
        if not stage:
            program = root / "workflow.yaml"
            program.write_text(PROGRAM)
            rid = (
                await api.run.start(
                    str(program), program, fmt=GRAPH_FORMAT, work_dir=str(root / "work")
                )
            ).run_id
        else:
            assert surface == prior["surface"], [
                k for k in surface if surface[k] != prior["surface"].get(k)
            ]
            rid, sid = prior["rid"], prior["sid"]
            assert (await api.run.get_run(rid)).status == "paused"
            assert orch.affiliation.resolve(sid).run_id == rid
            assert await api.run.driver_snapshot(rid) == prior["driver"]
            assert await api.run.session_infos(rid) == prior["members"]
            journal(api, prior)
            assert not calls
            await api.run.resume(rid)
        await asyncio.wait_for(active.wait(), 15)
        (sid,) = calls
        while True:
            driver = await api.run.driver_snapshot(rid)
            if (
                driver
                and driver["state"]["nodes"]["member"].get("workflow_controller_session_id") == sid
            ):
                break
            await asyncio.sleep(0.01)
        assert sid == prior.get("sid", sid)
        await api.run.pause(rid)
        assert not active.is_set() and (await api.run.get_run(rid)).status == "paused"
        assert orch.affiliation.resolve(sid).run_id == rid
        members = await api.run.session_infos(rid)
        assert [m["session_id"] for m in members] == [sid], members
        assert (root / "work/seed.log").read_text() == "once\n"
        events = journal(api, prior)
        for key in events:
            assert events[key][0] != prior.get(key, ["0"])[0]
        assert members[0]["state"] == "idle" and members[0]["stop_reason"] == "user_pause"
        assert not members[0]["in_flight"]
        kinds = [row["event_type"] for row in events["session"][1]]
        assert kinds.count("log_query") == kinds.count("session_activated") == stage + 1
        Path(f"../{stage}.events").write_text(json.dumps(events))
    finally:
        await orch.shutdown()
    try:
        events = journal(api, events)
        driver = await api.run.driver_snapshot(rid)
        assert driver["state"]["nodes"]["member"]["workflow_controller_session_id"] == sid
        Path(f"../{stage}.json").write_text(
            json.dumps(
                dict(events, surface=surface, rid=rid, sid=sid, driver=driver, members=members)
            )
        )
    finally:
        orch.run_store.close()
    assert calls == [sid] and exits == ([] if stage else [0])


def run_stage(stage):
    """给驱动调度和暂停收尾设置总时限。"""
    asyncio.run(asyncio.wait_for(host(Path.cwd(), stage), 45))


def rehearse(base):
    """仅创建新目录，不接收现有库，任一步异常即终止并留下证据。"""
    root = Path(tempfile.mkdtemp(prefix="kernel-cutover-")).resolve()
    print(base, root, flush=True)
    data = root / "data"
    (data / "work").mkdir(parents=True)
    env = dict(
        PATH=os.environ["PATH"],
        HOME=str(root),
        GIT_CONFIG_NOSYSTEM="1",
        GIT_AUTHOR_NAME="Test",
        GIT_COMMITTER_NAME="Test",
        GIT_AUTHOR_EMAIL="test@example.org",
        GIT_COMMITTER_EMAIL="test@example.org",
    )
    subprocess.run(["git", "init", "-q"], cwd=data / "work", env=env, check=True)
    old = root / "old"
    with (root / "sources.tar").open("w+b") as archive:
        subprocess.run(
            ["git", "archive", base, "packages/kernel/src", "packages/plugins/graph/src"],
            stdout=archive,
            check=True,
        )
        archive.seek(0)
        with tarfile.open(fileobj=archive) as source:
            source.extractall(old, filter="data")
    for stage, tree in enumerate([old, Path(__file__).resolve().parents[1], old]):
        env["SOURCE_TREE"] = str(tree)
        env["PYTHONPATH"] = os.pathsep.join(
            [
                str(Path(__file__).resolve().parent),
                str(tree / "packages/kernel/src"),
                str(tree / "packages/plugins/graph/src"),
                sysconfig.get_path("purelib"),
            ]
        )
        start = time.monotonic()
        with (root / f"{stage}.log").open("w") as log:
            result = subprocess.run(
                [
                    sys.executable,
                    "-S",
                    "-c",
                    f"from kernel_cutover import run_stage; run_stage({stage})",
                ],
                cwd=data,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        elapsed = time.monotonic() - start
        print(f"{stage} {tree} {elapsed:.3f}s exit={result.returncode}", flush=True)
        result.check_returncode()
        if not stage:
            shutil.copytree(data, root / "original")


if __name__ == "__main__":
    for base in BASES:
        rehearse(base)
