"""Leader election via a coordination.k8s.io Lease.

Runs in the internal runtime (see chopf.manager.system): always on, on
leaders and followers alike. At most one replica holds the lease at any
time; the holder runs the payload (shared cache + user controllers),
everyone else waits for the lease to expire. Run the operator n times —
exactly one reconciles.

All election state lives in the Lease object on the API server; the
reconcile loop is event-driven (informer) and timer-driven
(Requeue(after=...)) in equal measure: a crashed holder produces no
watch event, so followers schedule their own wake-up at expiry time.
Writes carry the cached resourceVersion, so acquisition races between
replicas are decided by the API server's optimistic concurrency: the
loser gets a 409, which the reconciler treats as an expected transient
and requeues.
"""

import logging
import random
import time
from datetime import UTC, datetime, timedelta

from lightkube.models.coordination_v1 import LeaseSpec
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.coordination_v1 import Lease

import chopf

from ...builder import resource_rbac
from ...config import load_config
from ...controller import Controller, Request
from ...exceptions import ObjectNotFound, Requeue

# Registered at import time — see crd.py for why. Only operators using
# leader election need the Lease rules; the generation-time switch is
# `[tool.chopf] leader-election` in pyproject.toml (default: true).
if load_config().leader_election:
    resource_rbac(Lease, verbs='get;list;watch;create;update')

log = logging.getLogger(__name__)


def utcnow():
    return datetime.now(UTC)


class LeaseController(Controller):
    resource = Lease

    # Timing, mirroring controller-runtime's defaults: followers force a
    # takeover once the observed renewTime is lease_duration old, the
    # holder renews every renew_interval, unexpected errors back off by
    # retry_period.
    lease_duration = 15
    renew_interval = 10
    retry_period = 2

    def __init__(self, manager, *args, **kwargs):
        self.manager = manager
        # Monotonic timestamp of our last successful acquire/renew — the
        # split-brain watchdog: if we have not renewed within a full
        # lease duration (API server unreachable?), another replica may
        # have taken over and we must step down.
        self._last_renewal = None
        # Only events for our own lease object matter.
        kwargs.setdefault('predicates', []).append(self._is_our_lease)
        super().__init__(*args, **kwargs)

    @property
    def identity(self):
        return self.manager.operator_id

    @property
    def lease_name(self):
        return self.manager.leader_election_id

    def _request(self):
        return Request(
            Lease,
            self.lease_name,
            namespace=self.manager.manager_namespace,
        )

    def _is_our_lease(self, event):
        obj = event.obj if hasattr(event, 'obj') else event.new
        return (
            obj.metadata.name == self.lease_name
            and obj.metadata.namespace == self.manager.manager_namespace
        )

    async def startup(self, client: chopf.Client):
        # Kick off the election loop: if the lease does not exist yet no
        # informer event will ever arrive, so the first reconcile must be
        # scheduled explicitly. From there every branch requeues itself.
        await self.queue.add(self._request())

    async def shutdown(self, client: chopf.Client):
        # Best-effort release, so a follower takes over within a second
        # instead of waiting out the full lease duration.
        if self._last_renewal is None:
            return
        try:
            lease = await client.get(self._request())
            if lease.spec.holderIdentity == self.identity:
                lease.spec.holderIdentity = ''
                lease.spec.leaseDurationSeconds = 1
                lease.spec.renewTime = utcnow()
                await client.update(lease)
        except Exception:
            log.exception('failed to release lease %s', self.lease_name)

    async def reconcile(self, client: chopf.Client, request: chopf.Request):
        try:
            lease = await client.get(request)
        except ObjectNotFound:
            lease = None

        if lease is None:
            # No lease yet: create it with ourselves as holder. A 409
            # means a rival created it first — the reconciler requeues
            # and the cache catches up.
            await self._try_create(client)
        elif lease.metadata.deletionTimestamp is not None:
            # The lease is going away; retry acquisition once it is gone.
            raise Requeue(after=self.retry_period)
        elif lease.spec.holderIdentity == self.identity:
            await self._renew(client, lease)
        elif self._is_expired(lease):
            await self._try_acquire(client, lease)
        else:
            self._follow(lease)

    def _is_expired(self, lease):
        renew_time = lease.spec.renewTime
        if renew_time is None:
            return True
        duration = lease.spec.leaseDurationSeconds or self.lease_duration
        # renewTime may come from another process: compared on the wall
        # clock, assuming roughly synchronized clocks across replicas.
        return utcnow() > renew_time + timedelta(seconds=duration)

    async def _try_create(self, client):
        now = utcnow()
        lease = Lease(
            metadata=ObjectMeta(
                name=self.lease_name,
                namespace=self.manager.manager_namespace,
            ),
            spec=LeaseSpec(
                holderIdentity=self.identity,
                acquireTime=now,
                renewTime=now,
                leaseDurationSeconds=self.lease_duration,
                leaseTransitions=0,
            ),
        )
        await client.create(lease)
        await self._gained_leadership()
        raise Requeue(after=self.renew_interval)

    async def _renew(self, client, lease):
        if (
            self._last_renewal is not None
            and time.monotonic() - self._last_renewal > self.lease_duration
        ):
            # We hold the lease on paper but have not renewed within a
            # full lease duration: another replica may have taken over.
            log.warning('lease %s renewal overdue, stepping down', lease.metadata.name)
            self._lost_leadership()
            raise Requeue(after=self.retry_period)
        lease.spec.renewTime = utcnow()
        await client.update(lease)
        await self._gained_leadership()
        raise Requeue(after=self.renew_interval)

    async def _try_acquire(self, client, lease):
        # The holder's lease has expired: take it over. The update
        # carries the cached resourceVersion; on a 409 a rival was
        # faster and the reconciler requeues.
        now = utcnow()
        lease.spec.holderIdentity = self.identity
        lease.spec.acquireTime = now
        lease.spec.renewTime = now
        lease.spec.leaseDurationSeconds = self.lease_duration
        lease.spec.leaseTransitions = (lease.spec.leaseTransitions or 0) + 1
        await client.update(lease)
        await self._gained_leadership()
        raise Requeue(after=self.renew_interval)

    def _follow(self, lease):
        # Held by a live peer: make sure the payload is stopped, then
        # wake up when the lease expires. A crashed holder produces no
        # watch event, so this timer is the failover path; the jitter
        # spreads out contenders (the API server decides the race).
        self._lost_leadership()
        renew_time = lease.spec.renewTime
        duration = lease.spec.leaseDurationSeconds or self.lease_duration
        remaining = (
            renew_time + timedelta(seconds=duration) - utcnow()
        ).total_seconds()
        raise Requeue(after=max(remaining, 0) + random.uniform(0, self.retry_period))

    async def _gained_leadership(self):
        if self._last_renewal is None:
            log.info('lease acquired: %s', self.lease_name)
        self._last_renewal = time.monotonic()
        # Idempotent: no-op while the payload is running.
        await self.manager.start()

    def _lost_leadership(self):
        if self._last_renewal is not None:
            log.info('lease lost: %s', self.lease_name)
        self._last_renewal = None
        # Idempotent: no-op while the payload is stopped.
        self.manager.stop_payload()
