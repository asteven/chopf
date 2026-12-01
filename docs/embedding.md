# The manager: running, runtime control, embedding

The manager ties everything together. The process-wide singleton is
available as `chopf.manager`; `chopf.controller()` and
`chopf.informer()` are shortcuts to its builder methods.

## Running standalone

```python
import chopf

if __name__ == '__main__':
    chopf.run(namespaces=['default'])
    # or: chopf.run(all_namespaces=True)
```

(`chopf run` does this for you — see [CLI](./cli.md).) Without
arguments, the manager watches the namespace of the current kubeconfig
context. `chopf.run(debug=True)` propagates errors instead of
collapsing them into a fatal error message.

## Embedding

chopf is not only a way to run kubernetes operators — the machinery
works as part of another application. `chopf.manager` is awaitable and
runs inside your own task group:

```python
import functools

import anyio
import chopf

async def main():
    async with anyio.create_task_group() as tg:
        tg.start_soon(run_webapp)
        tg.start_soon(functools.partial(chopf.manager, namespaces=['default']))

anyio.run(main)
```

Signals are your own business in this mode; stop the manager with
`chopf.manager.stop()` (which lets `await manager(...)` return) or by
cancelling the task group.

## High availability

Run the operator n times — exactly one reconciles. Replicas race for
the election; only the winner runs the payload (the shared cache and
your controllers). Followers run only the small internal runtime and
take over when the winner stops renewing.

Enable it where the replica count lives — the deployment, not the
code. If you scale an operator beyond one replica, set the election ID
next to `replicas:` in the manifest:

```
chopf run --leader-election-id my-operator --modules my.operator
# or: CHOPF_LEADER_ELECTION_ID=my-operator
```

Embedded managers use the manager method instead:

```python
import chopf

chopf.manager.enable_leader_election('my-operator')
```

The election ID identifies the operator: all its replicas must use the
same one, and different operators in the same namespace need different
ones. Identity per replica is automatic (`manager.operator_id`).

Mechanics: the election is backed by a
[Lease](https://kubernetes.io/docs/concepts/architecture/leases/) named
after the election ID in the manager's namespace. The timing follows
controller-runtime's defaults: the leader renews every 10 seconds,
followers take over after 15 seconds without a renewal. On graceful
shutdown the leader releases the lease, so failover happens within a
second.

Leader election needs `get;list;watch;create;update` on `leases`
(`coordination.k8s.io`) in the manager's namespace — included in the
generated RBAC (`chopf manifests`) automatically.

## Runtime control

Membership — which namespaces and resources are watched — can change
at any time, e.g. from HTTP handlers of an embedding application:

```python
await chopf.manager.add_namespace('team-a')
await chopf.manager.remove_namespace('team-a')

await chopf.manager.add_resource(version='v1', kind='ConfigMap')
await chopf.manager.remove_resource(version='v1', kind='ConfigMap')
```

Each call re-plans the informers, stores and controllers to match.
Calls are serialized, so concurrent callers (like web requests) are
safe. Before the manager has started, calls only record the membership;
the initial sync at startup applies it.

By default, namespace membership is driven by the cluster: a built-in
controller watches namespaces, and the ones you named (via
`namespaces=` or `add_namespace`) become active when they exist and are
`Active` in the cluster. Resource membership is driven by CRD
discovery.

Useful read-only state: `manager.namespaces` (configured namespaces),
`manager.resources` (registered resources), `manager.manager_namespace`
(the kubeconfig context namespace).

## Instrumentation

One observer sees everything worth measuring. Subclass
`chopf.Observer` and assign it before running:

```python
class MetricsObserver(chopf.Observer):
    def on_reconcile(self, gvk, request, duration, outcome):
        reconcile_histogram.labels(gvk=gvk, outcome=outcome).observe(duration)

chopf.manager.observer = MetricsObserver()
```

Hooks:

- `on_api_call(verb, gvk, duration, error)` — every API server call
  through the client
- `on_watch_event(gvk, event_type)` — every event an informer processes
- `on_reconcile(gvk, request, duration, outcome)` — every reconcile;
  outcomes are `success`, `requeue`, `temporary`, `permanent`,
  `not_found`, `conflict`, `error`

## Complete examples

- [examples/httpapi/](../examples/httpapi/) — a web app controlling
  namespace and resource membership at runtime
- [examples/podips/](../examples/podips/) — a web app serving live
  informer data
