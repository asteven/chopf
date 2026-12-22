from types import SimpleNamespace

import anyio
import pytest
from lightkube.core.exceptions import ApiError
from lightkube.core.internal_models import meta_v1
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.core_v1 import Pod
from lightkube.resources.events_v1 import Event

from chopf.client import AsyncClient, SyncClient
from chopf.controller import Request
from chopf.exceptions import ApiObjectNotFound


class DummyCache:
    def __init__(self):
        self.resources = set()
        self.namespaces = set()
        self.get_calls = []
        self.list_calls = []

    async def get(self, resource, namespace=None, name=None):
        self.get_calls.append((resource, namespace, name))
        return SimpleNamespace(name=name)

    async def list(self, resource, namespace=None):
        self.list_calls.append((resource, namespace))
        return [SimpleNamespace(namespace=namespace)]


class DummyAsyncAPI:
    def __init__(self):
        self.get_calls = []
        self.list_calls = []
        self.create_calls = []
        self.replace_calls = []
        self.patch_calls = []
        self.delete_calls = []

    async def get(self, resource, namespace=None, name=None):
        self.get_calls.append((resource, namespace, name))
        return SimpleNamespace(name=name)

    async def list(self, resource, namespace=None):
        self.list_calls.append((resource, namespace))
        for i in range(2):
            yield SimpleNamespace(idx=i)

    async def create(self, resource):
        self.create_calls.append(resource)
        return resource

    async def replace(self, resource):
        self.replace_calls.append(resource)
        return resource

    async def patch(self, resource, name=None, namespace=None, obj=None):
        self.patch_calls.append((resource, name, namespace, obj))
        return obj

    async def delete(self, resource, name=None, namespace=None):
        self.delete_calls.append((resource, name, namespace))
        return {'deleted': name}


@pytest.fixture
def pod_resource():
    pod = Pod(metadata={'name': 'pod', 'namespace': 'default'})
    pod.apiVersion = 'v1'
    pod.kind = 'Pod'
    return pod


@pytest.mark.anyio
async def test_async_client_get_prefers_cache(pod_resource):
    cache = DummyCache()
    cache.resources = {Pod}
    cache.namespaces = {'default'}
    api = DummyAsyncAPI()

    client = AsyncClient(api, cache)
    result = await client.get(request=Request(Pod, 'pod', namespace='default'))

    assert cache.get_calls == [(Pod, 'default', 'pod')]
    assert result.name == 'pod'
    assert api.get_calls == []


@pytest.mark.anyio
async def test_async_client_get_falls_back_to_api(pod_resource):
    cache = DummyCache()
    cache.resources = set()
    api = DummyAsyncAPI()

    client = AsyncClient(api, cache)
    result = await client.get(resource=Pod, name='pod', namespace='default')

    assert api.get_calls == [(Pod, 'default', 'pod')]
    assert result.name == 'pod'


@pytest.mark.anyio
async def test_async_client_get_raises_custom_on_api_error():
    cache = DummyCache()

    class FailingAPI(DummyAsyncAPI):
        async def get(self, *args, **kwargs):
            raise ApiObjectNotFound(Pod, 'pod', namespace='default')

    client = AsyncClient(FailingAPI(), cache)
    with pytest.raises(ApiObjectNotFound):
        await client.get(resource=Pod, name='pod', namespace='default')


@pytest.mark.anyio
async def test_sync_client_delegates_get_to_async_client(pod_resource):
    cache = DummyCache()
    cache.resources = {Pod}
    cache.namespaces = {'default'}
    api = DummyAsyncAPI()
    async_client = AsyncClient(api, cache)
    sync_client = SyncClient(async_client)

    request = Request(Pod, 'pod', namespace='default')
    result = await anyio.to_thread.run_sync(sync_client.get, request)

    assert result.name == 'pod'
    assert cache.get_calls == [(Pod, 'default', 'pod')]
    assert api.get_calls == []


@pytest.mark.anyio
async def test_sync_client_delegates_kwargs(pod_resource):
    cache = DummyCache()
    api = DummyAsyncAPI()
    async_client = AsyncClient(api, cache)
    sync_client = SyncClient(async_client)

    def call():
        return sync_client.patch(
            resource=Pod, name='pod', namespace='default', obj={'a': 1}
        )

    result = await anyio.to_thread.run_sync(call)

    assert result == {'a': 1}
    assert api.patch_calls == [(Pod, 'pod', 'default', {'a': 1})]


@pytest.mark.anyio
async def test_async_client_normalizes_api_results():
    pod = Pod(metadata=ObjectMeta(name='pod', namespace='default'))
    pod.apiVersion = 'v1'
    pod.kind = 'Pod'

    cache = DummyCache()
    api = DummyAsyncAPI()
    api.get = lambda resource, namespace=None, name=None: _ret(pod)
    api.create = lambda resource: _ret(pod)
    api.replace = lambda resource: _ret(pod)
    api.patch = lambda resource, name=None, namespace=None, obj=None: _ret(pod)

    assert pod.metadata.annotations is None

    client = AsyncClient(api, cache)
    for result in (
        await client.get(resource=Pod, name='pod', namespace='default'),
        await client.create(pod),
        await client.update(pod),
        await client.patch(resource=Pod, name='pod', namespace='default', obj={'a': 1}),
    ):
        assert result.metadata.annotations == {}
        assert result.metadata.labels == {}


async def _ret(value):
    return value


@pytest.mark.anyio
async def test_async_client_event(pod_resource):
    pod_resource.metadata['resourceVersion'] = '123'
    pod_resource.metadata['uid'] = 'some-uid'

    cache = DummyCache()
    api = DummyAsyncAPI()
    client = AsyncClient(api, cache, reporting_component='my-operator')

    result = await client.event(
        pod_resource, type='Warning', reason='BackOff', message='it broke'
    )

    (event,) = api.create_calls
    assert isinstance(event, Event)
    assert result is event
    assert event.type == 'Warning'
    assert event.reason == 'BackOff'
    assert event.action == 'BackOff'
    assert event.note == 'it broke'
    assert event.eventTime is not None
    # Reporting identity: component from the client, instance defaults
    # to the hostname.
    assert event.reportingController == 'my-operator'
    assert event.reportingInstance
    # The involved object is fully referenced.
    assert event.regarding.apiVersion == 'v1'
    assert event.regarding.kind == 'Pod'
    assert event.regarding.name == 'pod'
    assert event.regarding.namespace == 'default'
    assert event.regarding.resourceVersion == '123'
    assert event.regarding.uid == 'some-uid'
    # Names are generated off the involved object, in its namespace.
    # NB: no trailing dot - generateName must be an RFC 1123 subdomain
    # prefix or the API server rejects the event.
    assert event.metadata.namespace == 'default'
    assert event.metadata.generateName == 'pod-'
    # The deprecated core/v1 back-compat fields are NOT filled in: the
    # API server rejects them on create since ~k8s 1.3x.
    assert event.deprecatedSource is None
    assert event.deprecatedFirstTimestamp is None
    assert event.deprecatedLastTimestamp is None
    assert event.deprecatedCount is None


@pytest.mark.anyio
async def test_async_client_event_defaults(pod_resource):
    cache = DummyCache()
    api = DummyAsyncAPI()
    client = AsyncClient(api, cache)

    await client.event(pod_resource)

    (event,) = api.create_calls
    assert event.type == 'Normal'
    assert event.reason == 'Updated'
    assert event.note is None
    assert event.reportingController == 'chopf'


@pytest.mark.anyio
async def test_sync_client_delegates_event(pod_resource):
    cache = DummyCache()
    api = DummyAsyncAPI()
    sync_client = SyncClient(AsyncClient(api, cache))

    result = await anyio.to_thread.run_sync(
        sync_client.event, pod_resource, 'Normal', 'Updated', 'hello'
    )

    (event,) = api.create_calls
    assert result is event
    assert event.note == 'hello'


@pytest.mark.anyio
async def test_client_event_is_best_effort(pod_resource, caplog):
    """A rejected event must not fail the caller: it logs a warning and
    returns None."""

    class RejectingAPI(DummyAsyncAPI):
        async def create(self, resource):
            raise ApiError(status=meta_v1.Status(code=422, message='invalid'))

    cache = DummyCache()
    client = AsyncClient(RejectingAPI(), cache)

    with caplog.at_level('WARNING'):
        result = await client.event(pod_resource, reason='Provisioning', message='x')

    assert result is None
    assert 'Provisioning' in caplog.text
