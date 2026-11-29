from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING

import anyio
from anyio.streams.memory import (
    MemoryObjectReceiveStream,
    MemoryObjectSendStream,
)
from lightkube.core import resource as lkr

from .invocation import invoke
from .resources import identity
from .tasks import Task

if TYPE_CHECKING:
    from .controller.request import Request
    from .workqueue import Workqueue

__all__ = [
    'EventSource',
    'StreamReceiver',
]

log = logging.getLogger(__name__)

RequestIterable = Iterable['Request']
HandlerResult = RequestIterable | None
HandlerCallable = Callable[..., HandlerResult | Awaitable[HandlerResult]]
PredicateCallable = Callable[[object], bool | Awaitable[bool]]
ReceiverCallable = Callable[[MemoryObjectReceiveStream], Awaitable[None]]


class StreamReceiver(Task):
    """Receives the events of all informers of one resource.

    Informers send events into cloned send-ends of the receiver's memory
    stream (handed out via the stream property; Cache.attach wires
    receivers to informers). The receiver coroutine consumes the events
    from the receive end.
    """

    def __init__(self, resource: lkr.Resource, receiver: ReceiverCallable) -> None:
        super().__init__()
        self.resource = resource
        self.receiver = receiver
        self._tx: MemoryObjectSendStream | None = None
        self._rx: MemoryObjectReceiveStream | None = None
        self._streams: list[MemoryObjectSendStream] = []

    def __hash__(self) -> int:
        return hash(
            (
                identity.api_version(self.resource),
                identity.kind(self.resource),
                self.receiver,
            )
        )

    def __repr__(self) -> str:
        return (
            f'<{self.__class__.__name__} {identity.gvk(self.resource)} {self.receiver}>'
        )

    @property
    def stream(self) -> MemoryObjectSendStream:
        if self._tx is None:
            raise RuntimeError('event stream requested before the receiver was started')
        stream = self._tx.clone()
        self._streams.append(stream)
        return stream

    async def body(self, task_group, task_status) -> None:
        log.debug('starting %s', self)
        self._tx, self._rx = anyio.create_memory_object_stream()
        task_group.start_soon(self.receiver, self._rx)
        self._mark_started(task_status)
        log.debug('started %s', self)

    async def cleanup(self) -> None:
        # Close all the clones of our inbound stream that we handed out.
        for stream in self._streams:
            stream.close()
        log.debug('stopped %s', self)


class EventSource(StreamReceiver):
    """A stream receiver that turns events into requests on a workqueue.

    Events have to pass all predicates first; the handler then maps an
    event to the requests which are queued for reconcilation.
    """

    def __init__(
        self,
        queue: Workqueue,
        resource: lkr.Resource,
        handler: HandlerCallable,
        kwargs: dict | None = None,
        predicates: Sequence[PredicateCallable] | None = None,
    ) -> None:
        super().__init__(resource, receiver=self._receive_events)
        self.queue = queue
        self.handler = handler
        self.kwargs = kwargs if kwargs is not None else {}
        self.predicates = predicates

    async def _receive_events(self, rx: MemoryObjectReceiveStream) -> None:
        async with rx:
            async for event in rx:
                log.debug('received event: %s', event)
                should_run = True
                if self.predicates is not None:
                    for predicate in self.predicates:
                        predicate_result = await invoke(predicate, event)
                        if not predicate_result:
                            log.debug('predicate prevented event: %r', event)
                            should_run = False
                            break
                if should_run:
                    try:
                        requests = await invoke(self.handler, event, **self.kwargs)
                        if requests:
                            for request in requests:
                                await self.queue.add(request)
                    except Exception:
                        # TODO: proper error handling
                        log.exception('FAILED to process %s', event)
                        raise
