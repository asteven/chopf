import anyio
import pytest
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.core_v1 import Pod

from chopf.cache.events import CreateEvent, DeleteEvent, UpdateEvent
from chopf.cache.index import Indexer
from chopf.cache.informer import Informer


@pytest.fixture
def pod_factory():
    def factory(name: str, namespace: str | None = 'default', version: str = '1'):
        pod = Pod(metadata=ObjectMeta(name=name, namespace=namespace))
        pod.apiVersion = 'v1'
        pod.kind = 'Pod'
        pod.metadata.resourceVersion = version
        return pod

    return factory


@pytest.mark.anyio
async def test_informer_adds_object_and_dispatches_create_event(pod_factory):
    store = Indexer()
    informer = Informer(
        api_client=object(), store=store, resource=Pod, namespace='default'
    )
    tx, rx = anyio.create_memory_object_stream(10)
    informer.add_stream(tx)

    pod = pod_factory('foo')
    await informer._add_or_update(pod)

    with anyio.fail_after(1):
        event = await rx.receive()
    assert isinstance(event, CreateEvent)
    assert store.get(pod) is pod


@pytest.mark.anyio
async def test_informer_updates_object_and_dispatches_update_event(pod_factory):
    store = Indexer()
    informer = Informer(
        api_client=object(), store=store, resource=Pod, namespace='default'
    )
    tx, rx = anyio.create_memory_object_stream(10)
    informer.add_stream(tx)

    pod_v1 = pod_factory('foo', version='1')
    await informer._add_or_update(pod_v1)

    pod_v2 = pod_factory('foo', version='2')
    await informer._add_or_update(pod_v2)

    # first receive create, second update
    with anyio.fail_after(1):
        await rx.receive()  # CreateEvent
        event = await rx.receive()
    assert isinstance(event, UpdateEvent)
    assert event.old.metadata.resourceVersion == '1'
    assert event.new.metadata.resourceVersion == '2'


@pytest.mark.anyio
async def test_informer_delete_dispatches_delete_event(pod_factory):
    store = Indexer()
    informer = Informer(
        api_client=object(), store=store, resource=Pod, namespace='default'
    )
    tx, rx = anyio.create_memory_object_stream(10)
    informer.add_stream(tx)

    pod = pod_factory('foo')
    await informer._add_or_update(pod)
    await rx.receive()  # consume create

    await informer._delete(pod)

    with anyio.fail_after(1):
        event = await rx.receive()
    assert isinstance(event, DeleteEvent)
    assert pod.metadata.name not in {obj.metadata.name for obj in store.list()}


@pytest.mark.anyio
async def test_informer_normalizes_metadata_before_store_and_dispatch(pod_factory):
    store = Indexer()
    informer = Informer(
        api_client=object(), store=store, resource=Pod, namespace='default'
    )
    tx, rx = anyio.create_memory_object_stream(10)
    informer.add_stream(tx)

    pod = pod_factory('foo')
    assert pod.metadata.annotations is None

    await informer._process_event('LISTED', pod)

    with anyio.fail_after(1):
        event = await rx.receive()
    assert event.obj.metadata.annotations == {}
    assert event.obj.metadata.labels == {}
    assert event.obj.metadata.finalizers == []
    assert store.get(pod).metadata.annotations == {}


def test_cache_applies_informer_configs_to_created_informers():
    from chopf.cache import Cache

    def strip(obj):
        return obj

    cache = Cache(
        api_client=object(),
        informer_configs={Pod: {'transformer': strip, 'timeout': 5}},
    )

    informer = cache.get_informer(Pod, namespace='default')
    assert informer.transformer is strip
    assert informer.timeout == 5

    # Resources without config get the informer defaults.
    from lightkube.resources.core_v1 import Namespace

    other = cache.get_informer(Namespace)
    assert other.transformer is None
    assert other.timeout == 60


@pytest.mark.anyio
async def test_informer_applies_transformer_before_the_store(pod_factory):
    store = Indexer()

    def strip_managed_fields(obj):
        obj.metadata.managedFields = None
        return obj

    informer = Informer(
        api_client=object(),
        store=store,
        resource=Pod,
        namespace='default',
        transformer=strip_managed_fields,
    )

    pod = pod_factory('foo')
    pod.metadata.managedFields = [{'manager': 'kubectl'}]
    await informer._process_event('LISTED', pod)

    assert store.get(pod).metadata.managedFields is None
