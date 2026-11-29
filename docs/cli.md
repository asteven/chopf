# CLI reference

```
chopf [-v | -d] <command>
```

Global flags: `-v/--verbose` (info logs) and `-d/--debug` (debug logs;
with `run`, also propagate errors instead of collapsing them into a
fatal error message).

All commands take the same code-loading arguments, because registration
happens at import time:

- `--modules PKG.MOD` — importable packages/modules; packages are
  walked recursively. Can be given multiple times.
- `PATHS...` — plain python files, loaded as scripts.

The current working directory is added to `sys.path`.

## chopf run

Run the operator:

```
chopf run --modules my.operator
chopf run ./controller_pod.py
chopf -d run --modules my.operator --namespace default --namespace team-a
chopf run --modules my.operator --all-namespaces
```

Without `--namespace`/`--all-namespaces`, the manager watches the
namespace of the current kubeconfig context. Namespace and resource
membership is continuously reconciled with the cluster: namespaces that
(dis)appear and CRDs that come and go are picked up at runtime.

`--leader-election-id NAME` (or the `CHOPF_LEADER_ELECTION_ID` env var)
enables leader election: run any number of replicas, only one
reconciles. See [High availability](./embedding.md#high-availability).

## chopf crd

Print the CRDs for all custom resources registered in the given
modules (see [Custom resources](./resources.md)):

```
chopf crd --modules my.operator > crds.yaml
```

Needs no cluster access.

## chopf rbac

Print the RBAC roles collected from the given modules — the minimal
`get;list;watch` permissions registered automatically for every used
resource, plus everything declared with `chopf.rbac` /
`chopf.resource_rbac`:

```
chopf rbac --modules my.operator > rbac.yaml
```

Needs no cluster access.
