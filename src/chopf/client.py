import functools
import logging
import time

import anyio
from lightkube.core import resource as lkr
from lightkube.core.exceptions import ApiError

from . import events
from .controller import Request
from .exceptions import ApiObjectNotFound
from .observer import Observer
from .resources import identity, normalize_metadata

__all__ = [
    'Client',
]

log = logging.getLogger(__name__)


class Client:
    """Interface: End user interface to client and cache."""

    def _get_resource(self, request, resource):
        if request is not None:
            resource = request
        return resource

    def _get_resource_name_namespace(
        self, request=None, *, resource=None, name=None, namespace=None
    ):
        if isinstance(request, Request):
            resource = request.resource
            name = request.name
            namespace = request.namespace
        elif isinstance(request, lkr.Resource):
            resource = type(request)
            name = request.metadata.name
            namespace = request.metadata.namespace
        else:
            resource = self._get_resource(request, resource)
        return resource, name, namespace

    def _is_watched_resource(self, resource, namespace=None):
        return all(
            (
                (resource in self.cache.resources),
                (namespace is None or namespace in self.cache.namespaces),
            )
        )

    def get(self, request=None, *, resource=None, name=None, namespace=None):
        """Get from cache or api server."""
        raise NotImplementedError()

    def list(self, request=None, *, resource=None, namespace=None):
        """List from cache or api server."""
        raise NotImplementedError()

    def create(self, resource=None):
        """Create in API server."""
        raise NotImplementedError()

    def update(self, resource=None):
        """Update on API server."""
        raise NotImplementedError()

    def patch(
        self, request=None, *, resource=None, name=None, namespace=None, obj=None
    ):
        """Patch on API server."""
        raise NotImplementedError()

    def delete(self, request=None, *, resource=None, name=None, namespace=None):
        """Delete from API server."""
        raise NotImplementedError()

    def event(self, obj, type='Normal', reason='Updated', message=None):
        """Post an Event about an object (visible in kubectl describe)."""
        raise NotImplementedError()


class AsyncClient(Client):
    """Async end user interface to client and cache."""

    def __init__(
        self,
        api_client,
        cache,
        observer=None,
        reporting_component='chopf',
        reporting_instance=None,
    ):
        self.api_client = api_client
        self.cache = cache
        self.observer = observer or Observer()
        # Identity used as the source of posted events: the component
        # (the operator) and the instance (this pod/process, defaults
        # to the hostname).
        self.reporting_component = reporting_component
        self.reporting_instance = reporting_instance

    async def _observed(self, verb, resource, call):
        """Run an API server call, reporting it to the observer."""
        start = time.monotonic()
        error = None
        try:
            return await call()
        except Exception as e:
            error = e
            raise
        finally:
            duration = time.monotonic() - start
            self.observer.on_api_call(verb, identity.gvk(resource), duration, error)

    async def get(self, request=None, *, resource=None, name=None, namespace=None):
        if isinstance(request, Request):
            resource = request.resource
            namespace = request.namespace
            name = request.name
        else:
            resource = self._get_resource(request, resource)
        if self._is_watched_resource(resource, namespace=namespace):
            return await self.cache.get(
                resource,
                namespace=namespace,
                name=name,
            )
        else:
            try:
                result = await self._observed(
                    'get',
                    resource,
                    lambda: self.api_client.get(
                        resource, namespace=namespace, name=name
                    ),
                )
                return normalize_metadata(result)
            except ApiError as e:
                raise ApiObjectNotFound(resource, name, namespace=namespace) from e

    async def list(self, request=None, *, resource=None, namespace=None):
        if isinstance(request, Request):
            resource = request.resource
            namespace = request.namespace
        else:
            resource = self._get_resource(request, resource)
        if self._is_watched_resource(resource, namespace=namespace):
            return await self.cache.list(
                resource,
                namespace=namespace,
            )
        else:

            async def _list():
                return [
                    normalize_metadata(obj)
                    async for obj in self.api_client.list(resource, namespace=namespace)
                ]

            return await self._observed('list', resource, _list)

    async def create(self, resource):
        result = normalize_metadata(
            await self._observed(
                'create', resource, lambda: self.api_client.create(resource)
            )
        )
        # TODO: is this sane? or to much magic?
        # If the resource has a Status sub resource also create it.
        if (
            hasattr(resource, 'Status')
            and resource.status
            and resource.status != result.status
        ):
            status_resource = resource.Status.from_dict(result.to_dict())
            status_resource.status = resource.status
            status_result = await self.api_client.replace(status_resource)
            result.status = status_result.status
        return result

    async def update(self, resource):
        result = normalize_metadata(
            await self._observed(
                'update', resource, lambda: self.api_client.replace(resource)
            )
        )
        # TODO: is this sane? or to much magic?
        # Update the status subresouce if status has changed.
        if (
            hasattr(resource, 'Status')
            and resource.status
            and resource.status != result.status
        ):
            status_resource = resource.Status.from_dict(result.to_dict())
            status_resource.status = resource.status
            status_result = await self.api_client.replace(status_resource)
            result.status = status_result.status
        return result

    async def patch(
        self, request=None, *, resource=None, name=None, namespace=None, obj=None
    ):
        resource, name, namespace = self._get_resource_name_namespace(
            request, resource=resource, name=name, namespace=namespace
        )
        if obj is None and isinstance(request, lkr.Resource):
            obj = request
        result = await self._observed(
            'patch',
            resource,
            lambda: self.api_client.patch(
                resource, name=name, namespace=namespace, obj=obj
            ),
        )
        return normalize_metadata(result)

    async def delete(self, request=None, *, resource=None, name=None, namespace=None):
        resource, name, namespace = self._get_resource_name_namespace(
            request, resource=resource, name=name, namespace=namespace
        )
        return await self._observed(
            'delete',
            resource,
            lambda: self.api_client.delete(resource, name=name, namespace=namespace),
        )

    async def event(self, obj, type='Normal', reason='Updated', message=None):
        """Post an Event about an object.

        The event shows up in the Events section of ``kubectl describe``
        of the object and in ``kubectl get events``. The RBAC for
        posting events is part of chopf's generated manifests.

        Posting is best effort: if the API server rejects the event a
        warning is logged and None is returned - a failed event never
        fails the caller.
        """
        event = events.build_event(
            obj,
            type=type,
            reason=reason,
            message=message,
            reporting_component=self.reporting_component,
            reporting_instance=self.reporting_instance,
        )
        try:
            result = await self._observed(
                'create', event, lambda: self.api_client.create(event)
            )
        except ApiError as e:
            # Best effort: a rejected event (validation, RBAC, ...) must
            # never fail the reconcile that produced it.
            log.warning('failed to post %s event for %s: %s', reason, obj, e)
            return None
        return normalize_metadata(result)


def _sync_method(name):
    """Build a blocking wrapper around an AsyncClient method."""

    def method(self, *args, **kwargs):
        return anyio.from_thread.run(
            functools.partial(getattr(self._async_client, name), *args, **kwargs)
        )

    method.__name__ = name
    method.__doc__ = f'Blocking version of AsyncClient.{name}().'
    return method


class SyncClient:
    """Blocking adapter over AsyncClient.

    There is exactly one implementation of client behavior: AsyncClient.
    This adapter only changes the calling convention for sync
    reconcile/startup/shutdown functions running in a worker thread.
    """

    def __init__(self, async_client: AsyncClient):
        self._async_client = async_client

    def __repr__(self):
        return f'<SyncClient wrapping {self._async_client!r}>'


for _name in ('get', 'list', 'create', 'update', 'patch', 'delete', 'event'):
    setattr(SyncClient, _name, _sync_method(_name))
