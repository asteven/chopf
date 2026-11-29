"""Tests for Manager runtime setup and membership.

Seams under test:
- Runtime setup: _setup_runtime() creates the real components — the
  lightkube client (loaded from the fake KUBECONFIG in tests/conftest.py,
  never connected) and the real Cache — and the cache adopts the
  import-time store registry.
- Membership: add/remove namespace/resource re-plans the informer set
  through the real Cache and the real plan_informers. Informers are
  created but never started, so no API server is involved. Observed via
  cache.get_informers_by(), never through mocked internals.
"""

import anyio
import pytest
from lightkube import AsyncClient as LightkubeAsyncClient
from lightkube.resources.core_v1 import ConfigMap, Pod

from chopf.cache import Cache, Indexer
from chopf.manager.manager import Manager
from chopf.membership import ALL_NAMESPACES


@pytest.fixture
def manager():
    return Manager()


def informer_set(manager):
    return {
        (informer.resource, informer.namespace)
        for informer in manager.cache.get_informers_by()
    }


def test_runtime_components_are_not_created_at_instantiation(manager):
    """Importing chopf (e.g. for `chopf crd`/`chopf rbac`) must not
    require a kubeconfig: runtime components are created when the
    operator starts, never at import."""
    assert manager.async_api_client is None
    assert manager.cache is None
    assert manager.async_client is None
    assert manager.sync_client is None
    assert manager.internal_runtime is None
    assert manager.manager_namespace is None


def test_setup_runtime_creates_real_components(manager):
    # Registered at import time, before the cache exists.
    store = manager.get_store(Pod)

    manager._setup_runtime()

    assert isinstance(manager.async_api_client, LightkubeAsyncClient)
    assert isinstance(manager.cache, Cache)
    assert manager.cache.api_client is manager.async_api_client
    # The manager namespace comes from the kubeconfig context.
    assert manager.manager_namespace == 'default'
    # The cache adopted the import-time store registry.
    assert manager.cache.get_store(Pod) is store


@pytest.mark.anyio
async def test_namespaces_added_while_inactive_become_informers_at_startup(manager):
    manager._setup_runtime()
    await manager.add_resource(resource=Pod)

    # Not running yet: membership is only recorded, nothing is planned.
    await manager.add_namespace('ns-1')
    await manager.add_namespace('ns-2')
    assert informer_set(manager) == set()

    # The startup sync plans informers for the recorded membership.
    manager.is_active = True
    await manager.sync_membership()
    assert informer_set(manager) == {(Pod, 'ns-1'), (Pod, 'ns-2')}


@pytest.mark.anyio
async def test_add_remove_namespace_replans_informers_on_active_manager(manager):
    manager._setup_runtime()
    manager.is_active = True
    await manager.add_resource(resource=Pod)

    await manager.add_namespace('ns-1')
    assert informer_set(manager) == {(Pod, 'ns-1')}

    await manager.add_namespace('ns-2')
    assert informer_set(manager) == {(Pod, 'ns-1'), (Pod, 'ns-2')}

    await manager.remove_namespace('ns-1')
    assert informer_set(manager) == {(Pod, 'ns-2')}


@pytest.mark.anyio
async def test_remove_resource_stops_only_its_own_informers(manager):
    manager._setup_runtime()
    manager.is_active = True
    await manager.add_resource(resource=Pod)
    await manager.add_resource(resource=ConfigMap)
    await manager.add_namespace('ns-1')

    assert informer_set(manager) == {(Pod, 'ns-1'), (ConfigMap, 'ns-1')}

    await manager.remove_resource(resource=Pod)
    assert informer_set(manager) == {(ConfigMap, 'ns-1')}


@pytest.mark.anyio
async def test_all_namespaces_collapses_to_a_single_star_informer(manager):
    manager._setup_runtime()
    manager.all_namespaces = True
    manager.is_active = True
    await manager.add_resource(resource=Pod)

    # get_informers_by(resource=...) normalizes to the star informer.
    informers = manager.cache.get_informers_by(resource=Pod)
    assert [(i.resource, i.namespace) for i in informers] == [(Pod, ALL_NAMESPACES)]


def test_register_resource_makes_resource_known(manager):
    manager.register_resource(Pod)

    assert Pod in manager.resources


def test_store_returns_live_indexer_adopted_by_the_cache(manager):
    store = manager.store(Pod)
    assert isinstance(store, Indexer)

    manager._setup_runtime()

    assert manager.cache.get_store(Pod) is store


def test_controller_builder_cached(manager):
    builder_a = manager.controller(Pod)
    builder_b = manager.controller(Pod)

    assert builder_a is builder_b


def test_informer_builder_cached(manager):
    builder_a = manager.informer(Pod)
    builder_b = manager.informer(Pod)

    assert builder_a is builder_b


@pytest.mark.anyio
async def test_concurrent_membership_syncs_are_serialized(manager):
    """Embedded applications may call add/remove_namespace/resource
    concurrently (e.g. from HTTP handlers); syncs must not interleave."""
    manager._setup_runtime()
    manager.is_active = True
    await manager.add_resource(resource=Pod)

    active = 0
    max_active = 0
    real_sync = manager.cache.sync

    async def recording_sync():
        nonlocal active, max_active
        active += 1
        max_active = max(max_active, active)
        await anyio.sleep(0.05)
        active -= 1
        await real_sync()

    manager.cache.sync = recording_sync

    async with anyio.create_task_group() as tg:
        for i in range(5):
            tg.start_soon(manager.add_namespace, f'ns-{i}')

    assert max_active == 1
    assert informer_set(manager) == {(Pod, f'ns-{i}') for i in range(5)}


@pytest.mark.anyio
async def test_payload_start_is_idempotent(manager):
    """The LeaseController calls start() on every successful acquire and
    renew; a second start while the payload runs must be a no-op."""
    manager._payload_running = True
    # Would fail on _main_task_group (None) without the guard.
    await manager.start()


def test_stop_payload_does_not_exit_the_process(manager):
    """Losing the lease stops the payload but keeps the process — and
    its internal runtime — alive, so leadership can be re-acquired."""
    manager._payload_running = True
    manager.is_active = True

    manager.stop_payload()

    assert not manager._exit.is_set()
    assert manager._payload_running is False
    assert manager.is_active is False


def test_stop_payload_without_payload_is_a_noop(manager):
    manager._stop = None
    manager.stop_payload()
    assert manager._payload_running is False


def test_stop_exits_and_stops_the_payload(manager):
    manager._payload_running = True

    manager.stop()

    assert manager._exit.is_set()
    assert manager._payload_running is False


def test_enable_leader_election(manager):
    manager.enable_leader_election('my-operator')

    assert manager.leader_election is True
    assert manager.leader_election_id == 'my-operator'
