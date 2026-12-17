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

"""Check the final effect boundary independently from the earlier queue check."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from workflow_controller.config.settings import SessionConfig
from workflow_controller.core.control_leases import ControlLeases
from workflow_controller.core.run_host import RunHost
from workflow_controller.core.runs import RunStore
from workflow_controller.core.workspace.integration import (
    IntegrationCoordinator,
    MergeCandidate,
    WorkspaceTarget,
)
from workflow_controller.driver import factory
from workflow_controller.plugin.run_driver import SessionSpec
from workflow_controller.session.events import EventType
from workflow_controller.session.session import Session


@pytest.fixture
async def controlled(tmp_path):
    """Enable ownership only for this test group."""
    store = RunStore(tmp_path / "events.db")
    rid = (await store.create("p", "test")).run_id
    service = ControlLeases(store.db_path, lambda actor, run: actor in {"C1", "C2"})
    lease = service.claim(rid, "C1", initial_ready=True)
    try:
        yield store, service, lease
    finally:
        store.close()


async def test_stale_process_after_queue_admission(controlled, tmp_path, monkeypatch):
    """Change generation after enqueue, before the subprocess call."""
    store, service, lease = controlled
    blocked = asyncio.Event()
    release = asyncio.Event()
    failed = asyncio.Event()
    spawn = AsyncMock()
    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)

    class WaitingHost(RunHost):
        """Use the existing pre-spawn capture boundary as a deterministic barrier."""

        async def _automation_capture(self, *args):
            """Suspend after dispatch."""
            blocked.set()
            await release.wait()

        async def _handle_spawn_failure(self, *args):
            """No test event database is needed for the failure notice."""
            failed.set()

    host = WaitingHost(Mock(), store, Mock(), Mock(), lambda _: tmp_path, Mock())
    host.control = service
    with service.using(lease):
        host.start_process(lease.run_id, "exit 0", str(tmp_path))
        await blocked.wait()
        service.release(lease)
        service.claim(lease.run_id, "C2")
        release.set()
        await host.drain_process_spawns(lease.run_id, 2)
    assert failed.is_set()
    spawn.assert_not_awaited()


async def test_ownerless_and_late_session_work(controlled, tmp_path, monkeypatch):
    """Start and query must recheck even after the caller acquired a valid lease."""
    store, service, lease = controlled
    orch = Mock(start_session_with_config=AsyncMock())
    host = RunHost(orch, store, Mock(), Mock(), lambda _: tmp_path, Mock())
    host.control = service
    spec = SessionSpec("node", "work", str(tmp_path))
    with pytest.raises(PermissionError):
        await host.session_command(lease.run_id, "k", spec, "worker", None)
    orch.start_session_with_config.assert_not_awaited()

    driver = Mock()
    driver.prepare_model_and_env.return_value = ("", {})
    session = Session(config=SessionConfig(name="worker", run_id=lease.run_id))
    session.control = service

    def build(*args, **kwargs):
        """Replace the controller between driver construction and model invocation."""
        service.release(lease)
        service.claim(lease.run_id, "C2")
        return driver

    monkeypatch.setattr(factory, "create_driver", build)
    with service.using(lease):
        events = [event async for event in session.query("hello")]
    driver.query.assert_not_called()
    assert [event.event_type for event in events] == [EventType.ERROR, EventType.ITERATION_END]
    assert lease.token not in str(events)


@pytest.mark.parametrize("ownerless", [False, True])
async def test_final_publication_barrier(controlled, tmp_path, ownerless):
    """Even a fully prepared merge cannot swap the public head using a stale proof."""
    _, service, lease = controlled
    coordinator = IntegrationCoordinator(SimpleNamespace(tree_id=lease.run_id))
    coordinator.control = service
    coordinator.prepare_merge = AsyncMock(return_value=MergeCandidate("a", "b", ()))
    writes = []

    async def git(target, args, **kwargs):
        """Emulate clean checkout and observe any actual ref write."""
        if args[0] == "update-ref":
            writes.append(args)
        return "a" if args[0] == "rev-parse" else ""

    async def change_owner():
        """Interleave claim after preflight and before publication."""
        if not ownerless:
            service.release(lease)
            service.claim(lease.run_id, "C2")

    class Site(IntegrationCoordinator):
        """Use a local git substitute to record side effects."""

        async def _run_target_git(self, *args, **kwargs):
            """Capture parent-head updates."""
            return await git(*args, **kwargs)

    site = Site(SimpleNamespace(tree_id=lease.run_id))
    site.control = service
    site.prepare_merge = coordinator.prepare_merge

    async def publish():
        """Invoke the real merge protocol up to its last write."""
        await site.integrate_writer(
            writer_scope_id="s",
            parent_scope_id="p",
            base_commit="a",
            writer_head="b",
            parent_head="a",
            parent_target=WorkspaceTarget(tmp_path, True),
            merge_pathspecs=(),
            commit_message="merge",
            before_publish=change_owner,
        )

    with pytest.raises(PermissionError):
        if ownerless:
            await publish()
        else:
            with service.using(lease):
                await publish()
    assert not writes


async def test_unknown_effect_survives_claim(controlled):
    """Only the exact completion can resolve an already issued call."""
    _, service, lease = controlled
    with service.using(lease):
        done = service.begin_effect(lease.run_id, "query")
    service.release(lease)
    replacement = service.claim(lease.run_id, "C2")
    assert service.unresolved(replacement) == ("query",)
    done()
    assert service.unresolved(replacement) == ()


async def test_legacy_ownerless_requests_cannot_prepare_or_create_cwd(tmp_path):
    """Exercise actual coordinator assembly and pre-lease request signatures."""
    from workflow_controller.config.settings import AppConfig
    from workflow_controller.core.orchestrator import Orchestrator
    from workflow_controller.core.run_coordinator import RunCoordinator

    orch = Orchestrator(AppConfig(project_dir=str(tmp_path)), default_project_dir=tmp_path)
    store = orch.run_store
    run = await store.create("P1", "fake@1")
    coordinator = RunCoordinator(
        orchestrator=orch,
        run_store=store,
        bus=orch.bus,
        driver_factories={},
        affiliation=orch.affiliation,
    )
    service = ControlLeases(store.db_path, lambda actor, rid: actor == "C1")
    coordinator.bind_control(service)
    service.claim(run.run_id, "C1", initial_ready=True)
    try:
        config = SessionConfig(name="orphan", run_id=run.run_id, cwd=str(tmp_path))
        with pytest.raises(ValueError, match="admission"):
            await orch.start_session_with_config(config)
        with pytest.raises(ValueError, match="admission"):
            await orch.start_session_with_resume(config)
        assert not orch.pool.list_sessions()
        receipts = []
        host = RunHost(
            orch,
            store,
            orch.affiliation,
            lambda rid, note: receipts.append(note),
            coordinator.run_data_root,
            orch.bus,
        )
        host.control = service
        cwd = tmp_path / "unauthorized"
        host.start_process(run.run_id, "exit 0", str(cwd))
        await host.drain_process_spawns(run.run_id, 3)
        assert not cwd.exists()
        assert len(receipts) == 1 and receipts[0].exit_mark == "spawn_failed"
    finally:
        await coordinator.shutdown()
        store.close()


async def test_ownerless_recovery_checkout_is_refused_on_real_repository(controlled, tmp_path):
    """A caller may not bypass the normal publish gate by requesting checkout repair."""
    from workflow_controller.core.workspace.repository import (
        ROOT_INTEGRATION_REF,
        WorkspaceRepository,
    )

    _, service, lease = controlled
    root = tmp_path / "workspace"
    root.mkdir()
    (root / "note").write_text("original", encoding="utf-8")
    repo = WorkspaceRepository(root, tree_id=lease.run_id)
    refs = await repo.import_baseline(writer_local_pathspecs=())
    site = IntegrationCoordinator(repo)
    site.control = service
    head = refs.integration_head
    with pytest.raises(PermissionError):
        await site.publish_retraction(root, head, head, (), recovering=True)
    assert await repo.resolve_ref(ROOT_INTEGRATION_REF) == head
    assert (root / "note").read_text(encoding="utf-8") == "original"
    with service.using(lease):
        await site.publish_retraction(root, head, head, (), recovering=True)
