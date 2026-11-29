"""Tests for the controller's reconcile loop.

Seam under test: a really running Controller — real Workqueue, real
reconciler tasks, no API server. The reconcile function's outcome
(success, drop, retry with delay, retry with backoff) is observed
through the reconcile call record and public request state
(request.retries), never through stubbed queue internals.
"""

import contextlib
import itertools
import time
from collections import defaultdict

import anyio
import pytest
from lightkube.models.meta_v1 import ObjectMeta, OwnerReference
from lightkube.resources.core_v1 import Pod

from chopf.controller import Controller, Request
from chopf.exceptions import (
    Error,
    ObjectNotFound,
    PermanentError,
    Requeue,
    TemporaryError,
)


class DummyInformer:
    def __init__(self):
        self.streams = {}

    def has_stream(self, key):
        return key in self.streams

    def add_stream(self, stream, key):
        self.streams[key] = stream


class DummyCache:
    def __init__(self):
        self.synced = anyio.Event()
        self._informers = defaultdict(list)

    def add_informer(self, resource, informer):
        self._informers[resource].append(informer)

    def get_informers_by(self, resource):
        return list(self._informers.get(resource, []))

    def attach(self, receiver):
        for informer in self.get_informers_by(resource=receiver.resource):
            if not informer.has_stream(key=receiver):
                informer.add_stream(receiver.stream, key=receiver)

    def get_store(self, resource):
        raise NotImplementedError


@pytest.fixture(autouse=True)
def ensure_pod_defaults():
    Pod.apiVersion = 'v1'
    Pod.kind = 'Pod'


@pytest.fixture
async def base_controller():
    cache = DummyCache()
    informer = DummyInformer()
    cache.add_informer(Pod, informer)
    cache.synced.set()

    controller = Controller(
        async_client=object(),
        sync_client=object(),
        cache=cache,
        resource=Pod,
        reconcile=lambda client, request: None,
        wait_for_cache=False,
    )
    return controller


@contextlib.asynccontextmanager
async def running(controller):
    """Run the controller for real: queue, event sources, reconcilers."""
    async with anyio.create_task_group() as tg:
        await tg.start(controller)
        try:
            yield controller
        finally:
            tg.cancel_scope.cancel()


def make_request():
    return Request(Pod, 'foo', namespace='ns')


def intervals(calls):
    return [b - a for a, b in itertools.pairwise(calls)]


@pytest.mark.anyio
async def test_controller_adds_default_watch(base_controller):
    assert base_controller.event_sources
    assert base_controller.event_sources[0].resource is base_controller.resource


@pytest.mark.anyio
async def test_successful_reconcile_drains_the_queue(base_controller):
    processed = []

    async def reconcile(client, request):
        processed.append(request)

    base_controller.reconcile = reconcile
    request = make_request()

    async with running(base_controller) as controller:
        await controller.queue.add(request)
        # wait_idle only returns once done() was called for the request.
        with anyio.fail_after(1):
            await controller.wait_idle()

    assert processed == [request]


@pytest.mark.anyio
async def test_object_not_found_is_not_retried(base_controller):
    calls = []

    async def reconcile(client, request):
        calls.append(request)
        obj = Pod(metadata=ObjectMeta(name=request.name, namespace=request.namespace))
        raise ObjectNotFound(obj)

    base_controller.reconcile = reconcile

    async with running(base_controller) as controller:
        await controller.queue.add(make_request())
        with anyio.fail_after(1):
            await controller.wait_idle()
        # Grace window: a requeue (immediate, delayed or rate-limited)
        # would trigger another call well within this time.
        await anyio.sleep(0.2)

    assert len(calls) == 1


@pytest.mark.anyio
async def test_permanent_error_is_not_retried(base_controller):
    calls = []

    async def reconcile(client, request):
        calls.append(request)
        raise PermanentError('nope')

    base_controller.reconcile = reconcile

    async with running(base_controller) as controller:
        await controller.queue.add(make_request())
        with anyio.fail_after(1):
            await controller.wait_idle()
        # Grace window: see test_object_not_found_is_not_retried.
        await anyio.sleep(0.2)

    assert len(calls) == 1


@pytest.mark.anyio
async def test_temporary_error_is_retried_after_the_given_delay(base_controller):
    calls = []
    retried = anyio.Event()

    async def reconcile(client, request):
        calls.append(time.monotonic())
        if len(calls) == 1:
            raise TemporaryError('later', delay=0.2)
        retried.set()

    base_controller.reconcile = reconcile
    request = make_request()

    async with running(base_controller) as controller:
        await controller.queue.add(request)
        with anyio.fail_after(2):
            await retried.wait()

    assert len(calls) == 2
    assert calls[1] - calls[0] >= 0.15
    assert request.retries == 1


@pytest.mark.anyio
async def test_requeue_is_retried_immediately(base_controller):
    calls = []
    retried = anyio.Event()

    async def reconcile(client, request):
        calls.append(time.monotonic())
        if len(calls) == 1:
            raise Requeue()
        retried.set()

    base_controller.reconcile = reconcile

    async with running(base_controller) as controller:
        await controller.queue.add(make_request())
        with anyio.fail_after(1):
            await retried.wait()

    assert len(calls) == 2


@pytest.mark.anyio
async def test_requeue_with_delay_is_retried_after_the_delay(base_controller):
    calls = []
    retried = anyio.Event()

    async def reconcile(client, request):
        calls.append(time.monotonic())
        if len(calls) == 1:
            raise Requeue(after=0.2)
        retried.set()

    base_controller.reconcile = reconcile

    async with running(base_controller) as controller:
        await controller.queue.add(make_request())
        with anyio.fail_after(2):
            await retried.wait()

    assert len(calls) == 2
    assert calls[1] - calls[0] >= 0.15


@pytest.mark.anyio
async def test_unexpected_error_is_retried_with_growing_backoff(base_controller):
    calls = []

    async def reconcile(client, request):
        calls.append(time.monotonic())
        raise RuntimeError('boom')

    base_controller.reconcile = reconcile
    request = make_request()

    async with running(base_controller) as controller:
        await controller.queue.add(request)
        with anyio.fail_after(3):
            while request.retries < 4:
                await anyio.sleep(0.01)

    gaps = intervals(calls)
    # Real exponential backoff (base 5ms): the retry count comes from the
    # real rate limiter, and the intervals between calls keep growing.
    assert request.retries >= 4
    assert gaps[-1] >= 2 * gaps[0]
    assert gaps[-1] >= 0.03


@pytest.mark.anyio
async def test_successful_reconcile_resets_the_backoff(base_controller):
    calls = []

    async def reconcile(client, request):
        # Record the retry count as set by the previous failure handler
        # (reading it after the controller stopped would race with the
        # next handler run).
        calls.append(request.retries)
        if len(calls) == 2:
            return  # a single success between failures
        raise RuntimeError('boom')

    base_controller.reconcile = reconcile
    request = make_request()

    async with running(base_controller) as controller:
        await controller.queue.add(request)
        with anyio.fail_after(3):
            while len(calls) < 2:
                await anyio.sleep(0.01)
            # The queue is drained after the success; re-add manually.
            await controller.queue.add(request)
            while len(calls) < 4:
                await anyio.sleep(0.01)

    # The failure after the success observed a reset rate limiter:
    # its retry count is 0 again, not a continuation of the first failure.
    assert calls == [0, 0, 0, 0]


@pytest.mark.anyio
async def test_set_owner_reference_flags():
    owner = Pod(metadata=ObjectMeta(name='owner', namespace='default', uid='uid'))
    subject = Pod(metadata=ObjectMeta(name='child', namespace='default'))

    controller = Controller(
        async_client=object(),
        sync_client=object(),
        cache=DummyCache(),
        resource=Pod,
        reconcile=lambda c, r: None,
    )

    ref = controller.set_owner_reference(owner, subject, controller=True)
    assert isinstance(ref, OwnerReference)
    assert subject.metadata.ownerReferences[0].name == 'owner'


@pytest.mark.anyio
async def test_set_controller_reference_conflict():
    owner = Pod(metadata=ObjectMeta(name='owner', namespace='default', uid='uid'))
    subject = Pod(metadata=ObjectMeta(name='child', namespace='default'))
    subject.metadata.ownerReferences = [
        OwnerReference(
            apiVersion='v1', kind='Pod', name='other', uid='1', controller=True
        )
    ]

    controller = Controller(
        async_client=object(),
        sync_client=object(),
        cache=DummyCache(),
        resource=Pod,
        reconcile=lambda c, r: None,
    )

    with pytest.raises(Error):
        controller.set_controller_reference(owner, subject)
