"""Tests for the subclass front-end and the internal runtime.

Seams under test:
- ControllerSpec.from_class: a Controller subclass declares class
  attributes (resource, concurrent_reconciles, wait_for_cache) which
  become the frozen spec.
- InternalRuntime: materializes the built-in controllers with the
  runtime's own cache and clients — never the manager's shared,
  membership-driven cache — so a follower can run them without paying
  for the leader payload (see the module docstring of
  chopf.manager.system). The manager's own membership stays untouched.

Everything runs on real components: the lightkube client comes from the
fake KUBECONFIG in tests/conftest.py and is never connected.
"""

import pytest
from lightkube.resources.apiextensions_v1 import CustomResourceDefinition
from lightkube.resources.core_v1 import Namespace

from chopf.controller import Controller
from chopf.manager.controllers import CrdController
from chopf.manager.manager import Manager
from chopf.manager.system import InternalRuntime
from chopf.specs import ControllerSpec


@pytest.fixture
def manager():
    manager = Manager()
    manager._setup_runtime()
    return manager


def test_from_class_reads_declared_attributes():
    spec = ControllerSpec.from_class(CrdController)

    assert spec.controller_class is CrdController
    assert spec.resource is CustomResourceDefinition
    assert spec.concurrent_reconciles == 4
    # The internal runtime's cache is always running before its
    # controllers start, so they wait for it to be synced.
    assert spec.wait_for_cache is True
    # Handlers are methods on the instance, not spec fields.
    assert spec.reconcile is None


def test_from_class_requires_resource_declaration():
    class Broken(Controller):
        pass

    with pytest.raises(TypeError, match='resource'):
        ControllerSpec.from_class(Broken)


def test_internal_runtime_materializes_the_builtin_controllers(manager):
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()

    # CRD controller always; namespace controller only in namespaced mode.
    assert set(runtime.controllers) == {CustomResourceDefinition, Namespace}
    crd_controller = runtime.controllers[CustomResourceDefinition]
    assert isinstance(crd_controller, CrdController)
    # The manager is an explicit constructor dependency: the CRD
    # controller drives payload membership (add_resource/remove_resource).
    assert crd_controller.manager is manager


def test_internal_runtime_controllers_use_the_dedicated_cache(manager):
    """A follower never pays for the leader payload: the internal
    controllers work against the runtime's own cache and clients,
    never the manager's membership-driven cache."""
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()

    for controller in runtime.controllers.values():
        assert controller.cache is runtime.cache
        assert controller.async_client is runtime.async_client
        assert controller.cache is not manager.cache


def test_internal_runtime_skips_the_namespace_controller_when_cluster_wide(manager):
    manager.all_namespaces = True
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()

    assert set(runtime.controllers) == {CustomResourceDefinition}


def test_internal_runtime_cache_has_static_membership(manager):
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()
    runtime._configure_cache()

    # Exactly the internal resources, independent of payload membership.
    assert runtime.cache.resources == {CustomResourceDefinition, Namespace}
    # The manager's own membership is untouched by the internal runtime.
    assert manager.resources == set()
    assert manager.controllers == {}


def test_materialize_class_based_controller_registers_for_membership(manager):
    spec = ControllerSpec.from_class(CrdController)
    controller = manager._materialize_controller(spec)

    assert isinstance(controller, CrdController)
    assert controller.manager is manager
    assert controller.concurrent_reconciles == 4
    assert controller.wait_for_cache is True
    # Registered for membership-driven start/stop (sync_membership).
    assert manager.controllers[CustomResourceDefinition] is controller


def test_materialize_builder_spec_registers_a_plain_controller(manager):
    builder = manager.controller(CustomResourceDefinition)
    builder.reconcile()(lambda client, request: None)
    controller = manager._materialize_controller(builder.to_spec())

    assert type(controller) is Controller
    assert manager.controllers[CustomResourceDefinition] is controller


def test_internal_runtime_includes_the_lease_controller_with_leader_election():
    """Leader election gates the payload: the LeaseController joins the
    always-on runtime, so followers run it too."""
    manager = Manager(leader_election_id='test-leader')
    manager._setup_runtime()
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()

    from lightkube.resources.coordination_v1 import Lease

    from chopf.manager.controllers import LeaseController

    lease_controller = runtime.controllers[Lease]
    assert isinstance(lease_controller, LeaseController)
    assert lease_controller.manager is manager
    # The internal controllers work against the runtime's own cache.
    assert lease_controller.cache is runtime.cache


def test_internal_runtime_cache_watches_the_manager_namespace_with_leader_election():
    """Leases are namespaced: the manager's own namespace joins the
    internal cache membership so the lease informer is planned."""
    manager = Manager(leader_election_id='test-leader')
    manager._setup_runtime()
    runtime = InternalRuntime(manager)
    runtime._setup_controllers()
    runtime._configure_cache()

    from lightkube.resources.coordination_v1 import Lease

    assert runtime.cache.namespaces == {'default'}
    assert Lease in runtime.cache.resources
