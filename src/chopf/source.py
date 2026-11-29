from __future__ import annotations

import dataclasses
import logging
from collections.abc import Awaitable, Callable, Iterable, Sequence
from typing import TYPE_CHECKING, Any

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
]

log = logging.getLogger(__name__)

RequestIterable = Iterable['Request']
HandlerResult = RequestIterable | None
HandlerCallable = Callable[..., HandlerResult | Awaitable[HandlerResult]]
PredicateCallable = Callable[[Any], bool | Awaitable[bool]]


@dataclasses.dataclass
class EventSource(Task):
    queue: Workqueue
    resource: lkr.Resource
    handler: HandlerCallable
    kwargs: dict[str, Any] | None = None
    predicates: Sequence[PredicateCallable] | None = None

    def __post_init__(self) -> None:
        Task.__init__(self)
        self._informer_streams: dict[Any, Any] = {}
        self._streams: list[MemoryObjectSendStream[Any]] = []
        self._tx: MemoryObjectSendStream[Any] | None = None
        self._rx: MemoryObjectReceiveStream[Any] | None = None
        if self.kwargs is None:
            self.kwargs = {}

    def __repr__(self) -> str:
        return f'<{self.__class__.__name__} {identity.gvk(self.resource)}>'

    def __hash__(self) -> int:
        return hash(
            (
                identity.api_version(self.resource),
                identity.kind(self.resource),
                self.handler,
            )
        )

    async def event_stream_handler(self) -> None:
        if self._rx is None:
            raise RuntimeError(
                'event stream handler started before receiver was initialized'
            )
        async with self._rx:
            async for event in self._rx:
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
                        log.error('FAILED to process %s', event)
                        if hasattr(event, 'obj'):
                            print(event.obj)
                        elif hasattr(event, 'old'):
                            print(event.old)
                            print(event.new)
                        raise

    @property
    def stream(self) -> MemoryObjectSendStream[Any]:
        if self._tx is None:
            raise RuntimeError(
                'event stream requested before transmitter was initialized'
            )
        stream = self._tx.clone()
        self._streams.append(stream)
        return stream

    async def body(self, task_group, task_status) -> None:
        log.debug('starting %s', self)
        self._tx, self._rx = anyio.create_memory_object_stream()
        task_group.start_soon(self.event_stream_handler)
        self._mark_started(task_status)
        log.debug('started %s', self)

    async def cleanup(self) -> None:
        # Close all the clones of our inbound stream that we handed out.
        for stream in self._streams:
            stream.close()
        log.debug('stopped %s', self)
