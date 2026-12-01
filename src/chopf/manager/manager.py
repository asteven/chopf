import functools
import logging
import platform
import signal
import uuid

import anyio
import uvloop
from anyio import TASK_STATUS_IGNORED, CancelScope, open_signal_receiver
from anyio.abc import TaskStatus
from lightkube import AsyncClient as LightkubeAsyncClient
from lightkube.core.resource_registry import LoadResourceError, resource_registry

from .. import conversion, exceptions
from .. import webhook as webhook_module
from ..builder import resource_rbac
from ..cache import Cache, Indexer
from ..client import AsyncClient, SyncClient
from ..observer import Observer
from ..resources import custom_resource_registry, identity
from ..source import StreamReceiver
from ..webhook import WebhookServer
from .builders import ControllerBuilder, InformerBuilder
from .system import InternalRuntime

log = logging.getLogger(__name__)


async def signal_handler(scope: CancelScope):
    with open_signal_receiver(signal.SIGINT, signal.SIGTERM) as signals:
        async for signum in signals:
            if signum == signal.SIGINT:
                print('Ctrl+C pressed!')
            else:
                print('Terminated!')

            scope.cancel()
            return


class Manager:
    def __init__(self, leader_election_id=None):
        self.all_namespaces = False
        self.namespaces = None
        self.resources = set()
        self.debug = False
        # High availability: with leader election the payload (shared
        # cache + user controllers) only runs while this replica holds
        # the lease — run the operator n times, exactly one reconciles.
        # The LeaseController (internal runtime) acquires, renews and
        # loses the lease, starting and stopping the payload to match.
        # Setting an election ID is what turns leader election on.
        self.leader_election_id = leader_election_id
        # Whether the payload has been started (start() is idempotent:
        # the LeaseController calls it on every acquire/renew).
        self._payload_running = False
        # Instrumentation seam; assign your own Observer before run().
        self.observer = Observer()
        # Runtime components (lightkube client, cache, client facades,
        # internal runtime) are created when the operator actually
        # starts — never at import: importing chopf (e.g. to generate
        # CRD/RBAC manifests) must not require a kubeconfig, and nothing
        # at import time may hold references to runtime components.
        self.async_api_client = None
        self.cache = None
        self.async_client = None
        self.sync_client = None
        self.internal_runtime = None
        # The store registry is pure data (resource -> Indexer): usable
        # at import time for index registration, adopted by the Cache
        # when it is created at runtime.
        self._stores = {}
        self.is_active = False
        # The unique ID of this operator, used in leader election.
        self.operator_id = (
            f'{platform.node()}-{str(uuid.uuid4()).replace("-", "")[:10]}'
        )
        self._builders = {
            'controller': {},
            'informer': {},
        }
        # The namespace this manager runs in (set in _setup_runtime).
        self.manager_namespace = None
        # Conversion webhook (started only when any registered resource
        # declares conversions). Defaults match the generated manifests.
        self.webhook_port = webhook_module.DEFAULT_PORT
        self.webhook_cert_dir = webhook_module.DEFAULT_CERT_DIR
        self.webhook_server = None
        self._active_namespaces = set()
        self._active_resources = set()
        self._controllers = {}
        self._stream_receivers = {}
        # Custom resource registry; defaults to the process-wide registry
        # that import-time decorators register into, injectable for tests.
        self.custom_resources = custom_resource_registry
        self._main_task_group = None  # Main taskgroup
        self._task_group = None  # regular taskgroup
        self._stop = None
        self._exit = anyio.Event()
        # Serializes membership syncs: add/remove_namespace/resource may
        # be called concurrently (e.g. from HTTP handlers of an
        # embedding application).
        self._membership_lock = anyio.Lock()

    @property
    def leader_election(self):
        """Whether leader election is on — i.e. an election ID is set."""
        return self.leader_election_id is not None

    def enable_leader_election(self, leader_election_id):
        """Enable high availability via leader election.

        Run the operator n times: replicas race for the election —
        backed by a Lease object named after the election ID in the
        manager's namespace — and only the winner runs the payload
        (shared cache + user controllers): exactly one reconciles.
        Followers run only the small internal runtime and take over
        when the winner stops renewing.

        The election ID identifies the operator: all its replicas must
        use the same one, and different operators in the same namespace
        need different ones.
        """
        if not leader_election_id:
            raise exceptions.Error('leader election requires an election ID')
        self.leader_election_id = leader_election_id

    def __repr__(self):
        _id = id(self)
        # namespaces = self._active_namespaces
        namespaces = self.namespaces
        resources = {identity.gvk(resource) for resource in self.resources}
        return f'<Manager {self.operator_id} namespaces: {namespaces} resources: {resources}>'

    @property
    def controllers(self):
        """The materialized payload controllers, keyed by resource.

        Registered by _materialize_controller, started and stopped by
        sync_membership as membership changes."""
        return self._controllers

    def run(self, all_namespaces=False, namespaces=None, debug=False):
        self.debug = debug
        anyio.run(
            functools.partial(
                self,
                all_namespaces=all_namespaces,
                namespaces=namespaces,
                setup_signal_handler=True,
            ),
            backend_options={'loop_factory': uvloop.new_event_loop},
        )

    async def add_namespace(self, namespace):
        if not namespace in self._active_namespaces:
            log.info('namespace_added: %s', namespace)
            self._active_namespaces.add(namespace)
            await self.sync_membership()

    async def remove_namespace(self, namespace):
        if namespace in self._active_namespaces:
            log.info('namespace_removed: %s', namespace)
            self._active_namespaces.remove(namespace)
            await self.sync_membership()

    async def add_resource(self, resource=None, version=None, kind=None):
        if resource is None:
            resource = resource_registry.load(version, kind)
        if not resource in self._active_resources:
            log.info('resource_added: %s', identity.gvk(resource))
            self._active_resources.add(resource)
            await self.sync_membership()

    async def remove_resource(self, resource=None, version=None, kind=None):
        if resource is None:
            resource = resource_registry.load(version, kind)
        if resource in self._active_resources:
            log.info('resource_removed: %s', identity.gvk(resource))
            self._active_resources.remove(resource)
            await self.sync_membership()

    def stop_payload(self):
        """Stop the payload — shared cache and user controllers — without
        exiting the process.

        Leader election calls this when the lease is lost: the internal
        runtime keeps running, so the replica can acquire leadership
        later. The payload can be started again with start().
        """
        if not self._payload_running:
            return
        log.debug('stop payload %r', self)
        self._payload_running = False
        self.is_active = False
        if self._stop is not None:
            self._stop.set()
        if self._task_group:
            self._task_group.cancel_scope.cancel()

    def stop(self):
        log.debug('stop %r', self)
        self._exit.set()
        self.stop_payload()

    async def start(self):
        if self._payload_running:
            # Idempotent: the LeaseController calls start() on every
            # successful acquire and renew.
            return
        log.debug('start %r', self)
        self._payload_running = True
        self._stop = anyio.Event()
        try:
            await self._main_task_group.start(self._start)
        except BaseException:
            self._payload_running = False
            raise

    async def sync_membership(self):
        """Apply the active membership (resources x namespaces) to the
        payload: configure the shared cache, then start or stop stream
        receivers and controllers to match.

        No-op until the payload has been started: add/remove_* calls
        before startup only record the membership, the initial sync
        applies it. Concurrent calls are serialized.
        """
        if not self.is_active:
            log.debug('sync_membership: not active, membership only recorded')
            return

        async with self._membership_lock:
            self.cache.set_membership(
                self._active_resources,
                self._active_namespaces,
                self.all_namespaces,
            )

            # Start or stop stream receivers and connect them to their informers.
            for resource, stream_receivers in self._stream_receivers.items():
                if resource in self._active_resources:
                    for stream_receiver in stream_receivers:
                        if not stream_receiver.is_running:
                            await self._task_group.start(stream_receiver)
                        self.cache.attach(stream_receiver)
                else:
                    for stream_receiver in stream_receivers:
                        stream_receiver.stop()

            # Start or stop controllers and connect them to their informers.
            for resource, controller in self._controllers.items():
                if resource in self._active_resources:
                    if not controller.is_running:
                        await self._task_group.start(controller)
                else:
                    controller.stop()

            await self.cache.sync()

    def _collect_informer_configs(self):
        """Merge the informer builders' specs into per-resource configs
        for the shared informers.

        Informers are shared per resource, so their configuration
        (transformer, resync_after, timeout) is per resource too, no
        matter which builder registered it. Conflicting values for the
        same resource are a configuration error.
        """
        configs = {}
        for builder in self._builders['informer'].values():
            spec = builder.to_spec()
            config = configs.setdefault(spec.resource, {})
            for field in ('transformer', 'resync_after', 'timeout'):
                value = getattr(spec, field)
                if value is None:
                    continue
                if field in config and config[field] != value:
                    raise exceptions.Error(
                        f'conflicting informer configuration for '
                        f'{identity.gvk(spec.resource)}: {field!r} is '
                        f'configured more than once with different values'
                    )
                config[field] = value
        return configs

    def add_stream_receiver(self, stream_receiver):
        try:
            _list = self._stream_receivers[stream_receiver.resource]
        except KeyError:
            _list = self._stream_receivers[stream_receiver.resource] = []
        _list.append(stream_receiver)

    async def _verify_resources(self):
        # Ensure all resources we intend to use are actually usable,
        # and ignore the ones which are not.
        for resource in self.resources:
            try:
                resource_registry.load(
                    identity.api_version(resource), identity.kind(resource)
                )
                await self.add_resource(resource)
            except LoadResourceError:
                log.warning(
                    'ignoring unusable resource: %s',
                    identity.gvk(resource),
                )
                await self.remove_resource(resource)

    async def _start(self, task_status: TaskStatus[None] = TASK_STATUS_IGNORED):
        log.debug('starting %s', self)

        try:
            async with anyio.create_task_group() as tg:
                self._task_group = tg

                try:
                    # Verify resources.
                    await self._verify_resources()

                    # Start the cache and wait until it is running, so
                    # sync_membership can rely on its task group existing.
                    await tg.start(self.cache)

                    # From here on membership changes sync immediately;
                    # kick off the initial sync, which applies the
                    # membership recorded so far.
                    self.is_active = True
                    tg.start_soon(self.sync_membership)

                    log.info('started %s', self)
                    task_status.started()

                    # Wait until told otherwise.
                    await self._stop.wait()

                except anyio.get_cancelled_exc_class():
                    log.debug('canceled %s', self)
                    raise

                finally:
                    log.debug('stopping %s', self)

        finally:
            log.info('stopped %s', self)

    def _setup_runtime(self):
        """Create the runtime components: lightkube client, cache and
        client facades. Called when the operator actually starts
        (Manager.run/__call__), never at import — importing chopf must
        not require a kubeconfig."""
        self.async_api_client = LightkubeAsyncClient()
        # The cache adopts the store registry that was populated at
        # import time via store()/get_store().
        self.cache = Cache(self.async_api_client, stores=self._stores)
        self.cache.observer = self.observer
        self.async_client = AsyncClient(
            self.async_api_client, self.cache, observer=self.observer
        )
        self.sync_client = SyncClient(self.async_client)
        self.manager_namespace = self.async_api_client.namespace

    async def __call__(
        self, all_namespaces=False, namespaces=None, setup_signal_handler=False
    ):
        # Fresh exit event: anyio events are single-use, and the manager
        # may be run again after stop().
        self._exit = anyio.Event()
        self._setup_runtime()
        self.all_namespaces = all_namespaces
        if not self.all_namespaces:
            if namespaces is not None:
                self.namespaces = set(namespaces)
            else:
                self.namespaces = {self.async_api_client.namespace}

        log.debug('startup %s', self)

        # Configure the shared informers from the informer builders and
        # create their stream receivers.
        self.cache.informer_configs = self._collect_informer_configs()
        for builder in self._builders['informer'].values():
            log.debug('creating stream receivers from informer builder: %r', builder)
            spec = builder.to_spec()
            for receiver in spec.stream_receivers:
                stream_receiver = StreamReceiver(spec.resource, receiver)
                self.add_stream_receiver(stream_receiver)

        for builder in self._builders['controller'].values():
            log.debug('creating controller from builder: %r', builder)
            self._materialize_controller(builder.to_spec())

        self.internal_runtime = InternalRuntime(self)
        self.internal_runtime._setup_controllers()

        try:
            async with anyio.create_task_group() as tg:
                self._main_task_group = tg
                if setup_signal_handler:
                    tg.start_soon(signal_handler, tg.cancel_scope)

                # Internal controllers first: they run with their own
                # cache (no dependency on the shared one) and must be
                # synced before the payload starts. In an HA setup a
                # follower runs only this part — no shared cache, no
                # user controllers.
                await self.internal_runtime.start(tg)

                # The conversion webhook is stateless, so every replica
                # serves it — not just the leader: the Service spreads
                # API server calls across all pods. Only started when
                # some registered resource declares conversions.
                if conversion.registered(self.custom_resources):
                    self.webhook_server = WebhookServer(
                        conversion.conversion_asgi(self.custom_resources),
                        port=self.webhook_port,
                        cert_dir=self.webhook_cert_dir,
                    )
                    tg.start_soon(self.webhook_server.serve)

                # With leader election the LeaseController (internal
                # runtime) starts and stops the payload as leadership is
                # acquired and lost; without it the payload runs
                # unconditionally.
                if not self.leader_election:
                    tg.start_soon(self.start)

                # Wait until told otherwise.
                await self._exit.wait()

                # Let in-flight conversions finish before the task
                # group cancels everything else.
                if self.webhook_server is not None:
                    self.webhook_server.stop()
        except* exceptions.Error as eg:
            if self.debug:
                raise
            error_messages = []
            for error in exceptions.iterate_errors(eg):
                error_messages.append(str(error))
            raise exceptions.FatalError(' '.join(error_messages)) from eg

        log.debug('exiting %s', self)

    def _materialize_controller(self, spec):
        """Materialize a spec and register the controller for
        membership-driven start/stop."""
        controller = spec.materialize(
            manager=self,
            async_client=self.async_client,
            sync_client=self.sync_client,
            cache=self.cache,
            observer=self.observer,
        )
        self._controllers[spec.resource] = controller
        return controller

    def register_resource(self, resource):
        # Register minimal read-only RBAC so the informers and clients which
        # will be working with the resource can do their job.
        resource_rbac(resource, verbs='get;list;watch')
        self.resources.add(resource)

    def get_store(self, resource):
        """The store for a resource, from the manager's registry.

        Works at import time (no cache needed): the registry is pure
        data and is adopted by the Cache when it is created at runtime.
        """
        try:
            return self._stores[resource]
        except KeyError:
            return self._stores.setdefault(resource, Indexer())

    def store(self, resource):
        """Register the resource and return its live store.

        Stores are created eagerly at registration time, so indexers can
        be registered directly on the returned store via its index
        decorator.
        """
        self.register_resource(resource)
        return self.get_store(resource)

    def controller(self, resource, name=None):
        """Decorator that creates and returns a controller builder.

        Controllers are keyed by resource at runtime, so there can only
        be one controller per resource: registering a second one —
        under any name — is a configuration error.
        """
        _builders = self._builders['controller']
        self.register_resource(resource)
        if name is not None:
            key = name
        else:
            key = resource
        builder = _builders.get(key, None)
        if builder is None:
            for existing in _builders.values():
                if identity.gvk(existing.resource) == identity.gvk(resource):
                    raise exceptions.Error(
                        f'a controller for {identity.gvk(resource)} is '
                        f'already registered (name={existing.name!r}); '
                        f'only one controller per resource is supported'
                    )
            builder = ControllerBuilder(
                self,
                resource,
                name=name,
            )
            _builders[key] = builder
        return builder

    def informer(self, resource, name=None, resync_after=None, timeout=None):
        """Decorator that creates and returns a informer builder.

        The builder configures the shared informer for the resource:
        resync_after and timeout tune its list/watch behavior, the
        transform decorator registers a transformer applied to objects
        before they hit the store. Informers are shared per resource;
        conflicting values from different builders are an error,
        detected when the configs are merged (_collect_informer_configs).
        """
        _builders = self._builders['informer']
        self.register_resource(resource)
        if name is not None:
            key = name
        else:
            key = resource
        builder = _builders.get(key, None)
        if builder is None:
            builder = InformerBuilder(
                self,
                resource,
                name=name,
                resync_after=resync_after,
                timeout=timeout,
            )
            _builders[key] = builder
        else:
            if resync_after is not None:
                builder.resync_after = resync_after
            if timeout is not None:
                builder.timeout = timeout
        return builder
