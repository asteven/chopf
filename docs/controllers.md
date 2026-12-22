# Controllers

A controller reconciles objects of one kubernetes resource. Declare it
with the builder returned by `chopf.controller()`:

```python
from lightkube.resources.core_v1 import Pod

import chopf

podctl = chopf.controller(Pod)


@podctl.reconcile()
async def reconcile(client: chopf.Client, request: chopf.Request):
    pod = await client.get(request)
    print(f'reconciling {pod.metadata.name}')
```

Run it:

```
chopf run controller_pod.py
```

There can only be **one controller per resource** — registering a
second one (under any name) is a configuration error. Give the builder
a name with `chopf.controller(Pod, name='pod-janitor')` to make logs
and reprs clearer.

## The reconcile function

The reconcile function receives a client and a `chopf.Request`
(`resource`, `name`, `namespace`, `retries`) and is expected to be
idempotent: events collapse, so a request means "the desired state for
this object may have changed", not "this exact event happened".

Async functions run on the event loop and get the async client; sync
functions run in a thread pool and get a blocking client with the same
interface:

```python
@podctl.reconcile()
def reconcile(client: chopf.Client, request: chopf.Request):
    pod = client.get(request)   # blocking
```

Run several reconcilers concurrently:

```python
@podctl.reconcile(concurrency=4)
async def reconcile(client, request): ...
```

### Signaling outcomes by raising

| Raise | Effect |
|---|---|
| `chopf.ObjectNotFound` | request dropped (the object is gone; requeuing is pointless). Raised by `client.get()` — you normally let it propagate |
| `chopf.PermanentError` | request dropped (this reconcile will never succeed) |
| `chopf.TemporaryError(delay=10)` | requeued after `delay` seconds |
| `chopf.Requeue(after=None)` | requeued, immediately or after `after` seconds |
| any other exception | logged, requeued with exponential backoff |

A `409 Conflict` from the API server (stale cached view) is treated as
an expected transient and requeued with rate limiting, not logged as an
error.

Catch `ObjectNotFound` yourself only if you want to *react* to the
object being gone — e.g. clean up external state that isn't garbage
collected via owner references:

```python
@podctl.reconcile()
async def reconcile(client, request):
    try:
        pod = await client.get(request)
    except chopf.ObjectNotFound:
        await cleanup_external_state(request)
        return
    ...
```

Note the difference in telemetry: an uncaught `ObjectNotFound` is
observed with reconcile outcome `not_found`, while catching it and
returning counts as `success`.

## The client

`get()` and `list()` are served from the local cache when the resource
is watched (falling back to the API server otherwise);
`create()`, `update()`, `patch()`, `delete()` always go to the API
server. All of them accept a `Request` where that makes sense:

```python
pod = await client.get(request)
pods = await client.list(Pod, namespace='default')
await client.patch(request, obj={'metadata': {'labels': {'seen': 'true'}}})
```

For resources with a status subresource (see
[custom resources](./resources.md)), `create()` and `update()` sync the
status automatically when it changed.

`client.get()` raises `chopf.ObjectNotFound` when the object does not
exist.

`client.event()` posts an [Event](https://kubernetes.io/docs/reference/kubernetes-api/cluster-resources/event-v1/)
about an object, so users can follow what the operator does with
`kubectl describe` (Events section) and `kubectl get events`:

```python
await client.event(pod, type='Warning', reason='BackOff',
                   message=f'restart failed: {error}')
```

`type` is `'Normal'` or `'Warning'`, `reason` a short CamelCase token
(default `'Updated'`), `message` the human-readable text. The event's
source is reported as the client identity — `reporting_component`
(default `'chopf'`) and `reporting_instance` (defaults to the
hostname) on `AsyncClient`.

Posting is best effort: if the API server rejects the event a warning
is logged and `None` is returned — a failed event never fails a
reconcile.

The RBAC for posting events (`create` on `events.k8s.io` Events) is
part of the generated manifests — no declaration needed.

## Watches

A controller implicitly watches its own resource. Watch other resources
and map their events to requests with `@watch` — the handler receives
the event and yields requests:

```python
from lightkube.resources.core_v1 import ConfigMap

@podctl.watch(ConfigMap)
def configmap_changed(event):
    match event:
        case chopf.CreateEvent(obj=obj) | chopf.DeleteEvent(obj=obj):
            yield chopf.Request(Pod, name=obj.metadata.name,
                                namespace=obj.metadata.namespace)
```

For owned resources there is a shortcut: `watch_owner` enqueues the
owner (identified via `metadata.ownerReferences` with `controller: true`):

```python
chaos_ctl = chopf.controller(ChaosPod)
chaos_ctl.watch_owner(Pod)
```

Events are `chopf.CreateEvent(obj)`, `chopf.UpdateEvent(old, new)` and
`chopf.DeleteEvent(obj)` — dataclasses, so `match` works as above.

Set owner references with `chopf.set_controller_reference(owner, subject)`
/ `chopf.set_owner_reference(...)`.

## Predicates

Predicates filter events before they become requests. All registered
predicates must return true; sync and async predicates both work:

```python
@podctl.predicate()
def only_running(event):
    obj = getattr(event, 'obj', None) or getattr(event, 'new', None)
    return obj is not None and obj.status.phase == 'Running'
```

Predicates apply to all of the controller's watches.

## Indexes and the store

Every controller has a store for its resource (kept up to date by the
shared informer). Register indexers for fast lookups — at reconcile
time via `get_index`, at any time via the `store` property:

```python
@podctl.index('by_ip')
def by_ip(obj):
    return [item.ip for item in (obj.status.podIPs or [])]

# in reconcile:
running = podctl.get_index('namespace')['default']
```

A `namespace` index is built in.

> Objects obtained directly — from indexes, stores, or event handlers —
> are shared, read-only state. Never mutate them: besides corrupting
> the store for other consumers, mutating a field an index is built on
> silently breaks the index. The client's `get()`/`list()` return
> copies you may mutate; if you need to mutate anything else, copy it
> yourself.

## Startup, shutdown, background tasks

```python
@podctl.startup()
async def startup(client): ...    # once, before reconciling starts

@podctl.shutdown()
async def shutdown(client): ...   # once, on the way out (shielded)

@podctl.task()
async def refresh_tokens(client): ...  # background task for the
                                       # controller's lifetime
```

Sync functions work here too, with the same sync/async client rule.

## Complete examples

- [examples/controller_pod_async.py](../examples/controller_pod_async.py)
  and [controller_pod_sync.py](../examples/controller_pod_sync.py) —
  predicates, indexes, startup/shutdown, sync vs async reconcile
- [examples/controller_repset.py](../examples/controller_repset.py) —
  managing owned objects
- [examples/chaospod/](../examples/chaospod/) — a full custom-resource
  controller, the reference implementation
