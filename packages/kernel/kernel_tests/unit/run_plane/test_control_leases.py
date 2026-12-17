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

"""Exercise managed admission independently of legacy pause and Studio attachment."""

import asyncio
from dataclasses import replace

import pytest

from workflow_controller.core.control_leases import ControlLeases, Lease, Recoverable
from workflow_controller.core.resource_groups import ResourceGroupManager
from workflow_controller.core.runs import RunStore


async def test_expiry_boundary_and_recovery_visibility(tmp_path):
    """A dead controller cannot drive another turn or renew at the exact deadline."""
    now = [10.0]
    store = RunStore(tmp_path / "events.db")
    run_id = (await store.create("p", "test")).run_id
    other = (await store.create("p", "test")).run_id
    groups = ResourceGroupManager(store)
    leases = ControlLeases(
        store.db_path, lambda actor, rid: actor in {"C1", "C2"}, ttl=5, clock=lambda: now[0]
    )
    groups.bind_leases(leases)
    with pytest.raises(PermissionError):
        leases.claim(run_id, "studio")
    token = leases.claim(run_id, "C1", initial_ready=True)
    assert token.token not in repr(token)
    assert not groups.admission_open(run_id)
    assert groups.admission_open(other)
    with leases.using(token):
        assert groups.admission_open(run_id)
        groups.pause_admission(run_id)
        assert not groups.admission_open(run_id)
        groups.open_admission(run_id)
        now[0] += 4
        leases.renew(token)
        now[0] += 5
        assert not groups.admission_open(run_id)
        with pytest.raises(PermissionError):
            leases.renew(token)
    assert leases.list_recoverable("studio") == []
    assert leases.list_recoverable("C2") == [Recoverable(run_id, 1, "expired")]
    next_lease = leases.claim(run_id, "C2", initial_ready=True)
    with leases.using(next_lease):
        assert not groups.admission_open(run_id)
    with pytest.raises(PermissionError):
        leases.release(replace(next_lease, token=token.token))
    leases.release(next_lease)
    assert leases.list_recoverable("C1") == [Recoverable(run_id, 2, "released")]
    restarted = ControlLeases(store.db_path, lambda actor, rid: actor == "C1")
    assert restarted.claim(run_id, "C1").epoch == 3
    store.close()


async def test_claim_race_has_one_winner(tmp_path):
    """Two independent transactions cannot both mint a credential."""
    store = RunStore(tmp_path / "events.db")
    run_id = (await store.create("p", "test")).run_id
    service = ControlLeases(store.db_path, lambda actor, rid: True)
    results = await asyncio.gather(
        asyncio.to_thread(service.claim, run_id, "one"),
        asyncio.to_thread(service.claim, run_id, "two"),
        return_exceptions=True,
    )
    assert sum(isinstance(item, Lease) for item in results) == 1
    assert sum(isinstance(item, PermissionError) for item in results) == 1
    store.close()


async def test_deleted_group_cannot_regain_legacy_admission(tmp_path):
    """Deleting the row must not turn a stale task into an uncontrolled caller."""
    from workflow_controller.store.event_store import EventStore

    store = RunStore(tmp_path / "events.db")
    EventStore(store.db_path)
    run_id = (await store.create("p", "test")).run_id
    other = (await store.create("p", "test")).run_id
    service = ControlLeases(store.db_path, lambda actor, rid: actor == "C1")
    token = service.claim(run_id, "C1", initial_ready=True)
    with service.using(token):
        assert not service.admission_open(other)
        with pytest.raises(PermissionError):
            service.begin_effect(other, "start")
        await store.delete_run(run_id)
        assert not service.admission_open(run_id)
        with pytest.raises(PermissionError):
            service.begin_effect(run_id, "process")
    assert not service.admission_open(run_id)
    assert service.admission_open(other)
    store.close()
