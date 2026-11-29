"""Internal runtime: the always-on part of the operator.

Runs the built-in controllers (CRDs, namespaces, and — when enabled —
leader election) with a dedicated, static cache and their own clients —
independent of the manager's shared, membership-driven cache (the
"leader payload").

This separation serves two purposes:

- Startup ordering: the internal controllers observe the cluster (CRD
  discovery feeds resource registration, namespace observation feeds
  membership) and are fully synced before the payload — shared cache,
  resource verification, user controllers — is started.
- HA: a follower runs only this runtime — a couple of informers and
  controllers — and never pays memory/CPU for a shared cache nobody
  reads from. Leadership (LeaseController, once implemented) decides
  whether the payload runs alongside.
"""

import logging

from ..cache import Cache
from ..client import AsyncClient, SyncClient
from ..specs import ControllerSpec
from .controllers import CrdController, LeaseController, NamespaceController

log = logging.getLogger(__name__)


class InternalRuntime:
    """Owns the internal cache, clients and controllers."""

    def __init__(self, manager):
        self.manager = manager
        self.api_client = manager.async_api_client
        # A dedicated cache with static membership: informers for the
        # internal resources only, never driven by the membership planner.
        self.cache = Cache(self.api_client)
        self.cache.observer = manager.observer
        self.async_client = AsyncClient(
            self.api_client, self.cache, observer=manager.observer
        )
        self.sync_client = SyncClient(self.async_client)
        self._specs = []
        self._controllers = {}

    @property
    def controllers(self):
        return self._controllers

    def _materialize(self, spec):
        controller = spec.materialize(
            manager=self.manager,
            async_client=self.async_client,
            sync_client=self.sync_client,
            cache=self.cache,
            observer=self.manager.observer,
        )
        self._controllers[spec.resource] = controller
        return controller

    def _setup_controllers(self):
        """Register and materialize the built-in controllers."""
        specs = [ControllerSpec.from_class(CrdController)]
        if not self.manager.all_namespaces:
            specs.append(ControllerSpec.from_class(NamespaceController))
        if self.manager.leader_election:
            # Leader election gates the payload: the LeaseController
            # starts and stops it as the lease is acquired and lost.
            specs.append(ControllerSpec.from_class(LeaseController))
        for spec in specs:
            self._materialize(spec)
        self._specs = specs

    def _configure_cache(self):
        """Static membership: informers for the internal resources only.

        Leases are namespaced: with leader election the manager's own
        namespace joins the membership so the lease informer is planned.
        """
        namespaces = set()
        if self.manager.leader_election:
            namespaces.add(self.manager.manager_namespace)
        self.cache.set_membership({spec.resource for spec in self._specs}, namespaces)

    async def start(self, task_group):
        """Start the runtime inside the given task group.

        Returns once the internal controllers have been synced: informers
        have completed their initial list and the controllers have
        processed the initial cluster state.
        """
        # Start the cache task and create the informers, then start the
        # controllers so their event sources are connected before the
        # informers' initial list dispatches.
        await task_group.start(self.cache)
        self._configure_cache()
        for controller in self._controllers.values():
            await task_group.start(controller)

        # Now let the informers list; cache.synced releases the
        # controllers' reconcilers.
        await self.cache.sync()

        # Wait until the controllers have processed the initial state
        # (CRDs registered, namespaces observed) before the payload starts.
        for controller in self._controllers.values():
            await controller.wait_idle()
        log.info('internal runtime started')

    def stop(self):
        for controller in self._controllers.values():
            controller.stop()
        self.cache.stop()
        log.info('internal runtime stopped')
