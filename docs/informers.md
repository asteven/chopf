# Informers and stores

Informers keep local stores of kubernetes objects up to date. They can
be used **standalone, without controllers** — chopf works as a cache
library for applications that need a live, indexed view of cluster
state.

```python
from lightkube.resources.core_v1 import Pod

import chopf

pod_informer = chopf.informer(Pod)


@pod_informer.stream()
async def print_events(stream):
    async with stream:
        async for event in stream:
            print(event)


if __name__ == '__main__':
    chopf.run()
```

## Concepts

There is at most **one informer per resource and namespace** (or a
single cluster-wide one with `--all-namespaces`), no matter how many
consumers — controllers, streams, stores — use it. The informer builder
returned by `chopf.informer(Resource)` is the configuration point for
that shared informer; calling `chopf.informer()` for the same resource
again returns the same builder.

The informer keeps a **store** (with a built-in `namespace` index) and
dispatches an event for every change: `chopf.CreateEvent(obj)`,
`chopf.UpdateEvent(old, new)`, `chopf.DeleteEvent(obj)`.

## Streams

`@stream()` registers a receiver coroutine that gets a receive stream
of all events. Any number of receivers can be registered; each gets its
own stream.

## Transforms

A transformer is applied to every object **before it hits the store** —
the right place to shrink objects, e.g. strip `managedFields` to cut
the store's memory footprint:

```python
@pod_informer.transform()
def strip_managed_fields(obj):
    obj.metadata.managedFields = None
    return obj
```

Because the informer is shared, there can only be one transformer per
resource; conflicting transformers are a startup error.

## Tunables

`resync_after` and `timeout` tune the informer's list/watch behavior
and are given when getting the builder:

```python
chopf.informer(Pod, resync_after=3600, timeout=120)
```

- `timeout`: seconds allowed for the initial list.
- `resync_after`: seconds after which the informer re-lists (defaults
  to ~10 hours with jitter).

## Indexes and the store

The store is queryable at any time — at import time it simply starts
out empty and fills once the manager runs:

```python
@pod_informer.index('by_ip')
def by_ip(obj):
    return [item.ip for item in (obj.status.podIPs or [])]


# later, e.g. in a request handler of your app:
pods = pod_informer.get_index('by_ip')['10.1.0.7']
all_pods = pod_informer.store.list()
in_default = pod_informer.get_index('namespace')['default']
```

Objects obtained directly — from indexes, stores, or event handlers —
are shared, read-only state. Never mutate them: besides corrupting the
store for other consumers, mutating a field an index is built on
silently breaks the index. If you need a mutable object, get it through
the [client](./controllers.md#the-client) (which returns copies) or
copy it yourself.

## Complete examples

- [examples/informer.py](../examples/informer.py) — streams and transforms
- [examples/podips/](../examples/podips/) — a web app serving live,
  indexed pod data from an informer's store
