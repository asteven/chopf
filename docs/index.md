# Concepts and architecture

chopf is a kubernetes controller runtime. Its parts, from the bottom up:

- **Store / Index**: a local store for kubernetes objects. Indexers
  provide named, indexed views of a store (a `namespace` index is
  built in).
- **Informer**: lists and watches one resource in one namespace (or
  cluster-wide), keeps its store up to date and dispatches events
  (`CreateEvent`, `UpdateEvent`, `DeleteEvent`) to attached consumers.
  Informers are *shared*: there is at most one informer per resource
  and namespace, no matter how many consumers.
- **Cache**: owns the stores and the informer pool. Given a membership
  (which resources in which namespaces) it plans which informers must
  exist, creates and starts them, and purges what is no longer wanted.
- **Workqueue**: deduplicating, rate-limited queue of reconcile
  requests. Multiple events for the same object collapse into one
  reconcile; failures retry with exponential backoff.
- **Controller**: turns events into requests (via watches and
  predicates), and processes them with a pool of reconcilers.
- **Manager**: ties everything together. It observes the cluster (CRD
  and namespace discovery are built-in controllers), tracks which
  resources and namespaces are *active*, and continuously reconciles
  the desired state — informers, stream receivers, controllers — with
  the actual one.

The event flow:

```
API server --list/watch--> Informer --> Store
                             |
                             v (events)
                       StreamReceiver / EventSource
                             | (predicates, handler)
                             v (requests)
                         Workqueue --> Reconciler(s) --> client --> API server
```

## The three public seams

Everything a user needs is exported from the top-level `chopf` package,
and the API is organized around three seams:

- **`chopf.controller(Resource)`** — everything about reconciling a
  resource: the reconcile function, watches, predicates, indexers,
  startup/shutdown hooks, background tasks. See
  [Controllers](./controllers.md).
- **`chopf.informer(Resource)`** — everything about the shared
  informer for a resource: event streams, transforms, list/watch
  tunables, indexers, store access. Informers can be used standalone,
  without controllers. See [Informers and stores](./informers.md).
- **`chopf.manager`** — running the operator, runtime control
  (adding/removing namespaces and resources on the fly), embedding
  chopf into another application, instrumentation. See
  [The manager](./embedding.md).

## Import time vs runtime

Registration is declarative and happens at **import time**: decorators
collect frozen *specs* and never touch the cluster. Importing your
modules (e.g. for `chopf crd` or `chopf rbac`) requires no kubeconfig
and starts nothing.

Everything runtime — the API client, the cache, informers,
controllers — is created when the manager starts, and all runtime
wiring happens in one place: the manager materializes the specs into
running components.

## Membership

The manager's dynamic state is the set of active *resources* and
*namespaces*. At startup, built-in controllers (running in their own
internal runtime, with their own small cache) observe CRDs and
namespaces; resources whose CRD exists and namespaces that are active
become part of the membership. When membership changes, the manager
re-plans: informers are created or stopped, stores purged, controllers
started or stopped. You can drive the same machinery yourself at
runtime — see [The manager](./embedding.md).

## Structured concurrency

All runtime components are tasks in one [anyio](https://anyio.readthedocs.io/)
task tree. Stopping the manager cancels the tree; structured
concurrency takes care of the rest. Sync and async user functions are
both supported throughout: async functions run on the event loop, sync
functions run in a thread pool and receive a blocking client.
