"""Tests for leader election in LeaseController.

One reconcile method, four situations:

- no lease yet            -> create it with ourselves as holder (leader)
- held by us              -> renew, unless renewal is overdue (watchdog)
- held by a peer, expired -> take over (optimistic concurrency: a 409
                             means a rival won, the reconciler requeues)
- held by a live peer     -> follow: payload stopped, wake up at expiry

The manager seam is start()/stop_payload(): leadership transitions drive
the payload, never the process (a lost lease must not exit).
"""

import time
from datetime import UTC, datetime, timedelta

import pytest
from lightkube.models.coordination_v1 import LeaseSpec
from lightkube.models.meta_v1 import ObjectMeta, Status
from lightkube.resources.coordination_v1 import Lease

from chopf import exceptions
from chopf.controller import Request
from chopf.exceptions import ApiError, ObjectNotFound, Requeue
from chopf.manager.controllers.lease import LeaseController


def utcnow():
    return datetime.now(UTC)


def make_lease(holder='someone-else', renewed_ago=0, duration=15, transitions=3):
    return Lease(
        metadata=ObjectMeta(
            name='test-leader',
            namespace='default',
            resourceVersion='100',
        ),
        spec=LeaseSpec(
            holderIdentity=holder,
            acquireTime=utcnow(),
            renewTime=utcnow() - timedelta(seconds=renewed_ago),
            leaseDurationSeconds=duration,
            leaseTransitions=transitions,
        ),
    )


class FakeClient:
    """Records writes; serves a preset lease (or none)."""

    def __init__(self, lease=None):
        self.lease = lease
        self.created = []
        self.updated = []

    async def get(self, request):
        if self.lease is None:
            raise ObjectNotFound(request)
        return self.lease

    async def create(self, resource):
        self.created.append(resource)
        return resource

    async def update(self, resource):
        self.updated.append(resource)
        return resource


class ManagerStub:
    operator_id = 'test-operator-1'
    leader_election_id = 'test-leader'
    manager_namespace = 'default'

    def __init__(self):
        self.started = 0
        self.stopped = 0

    async def start(self):
        self.started += 1

    def stop_payload(self):
        self.stopped += 1


@pytest.fixture
def manager():
    return ManagerStub()


@pytest.fixture
def controller(manager):
    return LeaseController(manager, None, None, None, Lease)


def request():
    return Request(Lease, 'test-leader', namespace='default')


@pytest.mark.anyio
async def test_missing_lease_is_created_with_ourselves_as_holder(controller, manager):
    client = FakeClient(lease=None)

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    # Renewing loop scheduled.
    assert exc_info.value.after == controller.renew_interval
    (lease,) = client.created
    assert lease.metadata.name == 'test-leader'
    assert lease.metadata.namespace == 'default'
    assert lease.spec.holderIdentity == 'test-operator-1'
    assert lease.spec.leaseDurationSeconds == controller.lease_duration
    # We hold the lease: the payload runs.
    assert manager.started == 1
    assert manager.stopped == 0


@pytest.mark.anyio
async def test_held_lease_is_renewed(controller, manager):
    lease = make_lease(holder='test-operator-1', renewed_ago=8)
    client = FakeClient(lease)
    controller._last_renewal = time.monotonic() - 8

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    assert exc_info.value.after == controller.renew_interval
    (updated,) = client.updated
    # Renewed just now, identity untouched.
    assert updated.spec.renewTime > utcnow() - timedelta(seconds=5)
    assert updated.spec.holderIdentity == 'test-operator-1'
    assert updated.spec.leaseTransitions == 3
    assert manager.started == 1
    assert manager.stopped == 0


@pytest.mark.anyio
async def test_overdue_renewal_steps_down(controller, manager):
    """Watchdog: we hold the lease on paper but have not successfully
    renewed within a full lease duration — another replica may have
    taken over."""
    lease = make_lease(holder='test-operator-1', renewed_ago=1)
    client = FakeClient(lease)
    controller._last_renewal = time.monotonic() - 20

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    assert exc_info.value.after == controller.retry_period
    # No renewal attempted; payload stopped.
    assert client.updated == []
    assert controller._last_renewal is None
    assert manager.stopped == 1


@pytest.mark.anyio
async def test_expired_lease_is_taken_over(controller, manager):
    lease = make_lease(holder='dead-peer', renewed_ago=20, duration=15)
    client = FakeClient(lease)

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    assert exc_info.value.after == controller.renew_interval
    (updated,) = client.updated
    assert updated.spec.holderIdentity == 'test-operator-1'
    assert updated.spec.leaseTransitions == 4
    # Optimistic concurrency: the cached resourceVersion decides the race.
    assert updated.metadata.resourceVersion == '100'
    assert manager.started == 1
    assert manager.stopped == 0


@pytest.mark.anyio
async def test_live_peer_lease_means_following(controller, manager):
    lease = make_lease(holder='live-peer', renewed_ago=5, duration=15)
    client = FakeClient(lease)

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    # Wake up around expiry time (~10s), plus jitter (<= retry_period).
    assert 9 < exc_info.value.after <= 10 + controller.retry_period
    assert client.updated == []
    assert manager.started == 0
    assert manager.stopped == 1


@pytest.mark.anyio
async def test_losing_the_lease_stops_the_payload(controller, manager):
    """A leader that observes a live peer holding the lease steps down."""
    lease = make_lease(holder='live-peer', renewed_ago=0, duration=15)
    client = FakeClient(lease)
    controller._last_renewal = time.monotonic()

    with pytest.raises(Requeue):
        await controller.reconcile(client, request())

    assert controller._last_renewal is None
    assert manager.stopped == 1


@pytest.mark.anyio
async def test_lease_being_deleted_is_retried(controller, manager):
    lease = make_lease(holder='dead-peer')
    lease.metadata.deletionTimestamp = utcnow()
    client = FakeClient(lease)

    with pytest.raises(Requeue) as exc_info:
        await controller.reconcile(client, request())

    assert exc_info.value.after == controller.retry_period
    assert client.updated == []
    assert manager.started == 0


@pytest.mark.anyio
async def test_create_conflict_propagates(controller, manager):
    """A rival created the lease first: the reconciler treats 409 as an
    expected transient and requeues — reconcile must not swallow it."""

    class ConflictingClient(FakeClient):
        async def create(self, resource):
            raise ApiError(status=Status(code=409, message='already exists'))

    with pytest.raises(ApiError):
        await controller.reconcile(ConflictingClient(lease=None), request())

    assert manager.started == 0


@pytest.mark.anyio
async def test_shutdown_releases_the_lease(controller, manager):
    lease = make_lease(holder='test-operator-1')
    client = FakeClient(lease)
    controller._last_renewal = time.monotonic()

    await controller.shutdown(client)

    (released,) = client.updated
    assert released.spec.holderIdentity == ''
    # Expires almost immediately: a follower takes over within a second
    # instead of waiting out the full lease duration.
    assert released.spec.leaseDurationSeconds == 1


@pytest.mark.anyio
async def test_shutdown_without_leadership_is_a_noop(controller, manager):
    client = FakeClient(make_lease(holder='live-peer'))

    await controller.shutdown(client)

    assert client.updated == []


@pytest.mark.anyio
async def test_startup_kicks_off_the_election_loop(controller):
    """Without a lease there are no informer events — the first
    reconcile must be scheduled explicitly."""
    import anyio

    async with anyio.create_task_group() as tg:
        await tg.start(controller.queue)
        await controller.startup(None)
        with anyio.fail_after(1):
            item = await controller.queue.get()
        assert item == request()
        controller.queue.stop()


def test_only_events_for_our_lease_pass_the_predicate(controller, manager):
    from chopf.cache import CreateEvent, UpdateEvent

    ours = make_lease()
    other = make_lease()
    other.metadata.name = 'other-lease'

    assert controller._is_our_lease(CreateEvent(obj=ours)) is True
    assert controller._is_our_lease(UpdateEvent(old=ours, new=ours)) is True
    assert controller._is_our_lease(CreateEvent(obj=other)) is False


def test_leader_election_is_on_when_an_election_id_is_set():
    from chopf.manager.manager import Manager

    # No two sources of truth: the election ID is the switch.
    assert Manager().leader_election is False
    assert Manager(leader_election_id='test-leader').leader_election is True


def test_enable_leader_election_requires_an_id():
    from chopf.manager.manager import Manager

    with pytest.raises(exceptions.Error, match='election ID'):
        Manager().enable_leader_election('')
