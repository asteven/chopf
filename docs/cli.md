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

## chopf manifests

Generate the full, flat manifest tree for an operator (default:
`./config`, override with `--output-dir`):

```
chopf manifests --modules my.operator
```

produces:

```
config
├── crd.yaml                  # all registered CRDs
├── deployment.yaml           # apps/v1 Deployment running `chopf run`
├── kustomization.yaml        # scaffolded once, then owned by you
└── rbac
    ├── role.yaml             # RBAC roles collected from the modules
    ├── role_binding.yaml     # binds the ClusterRole to the service account
    └── service_account.yaml
```

All files except `kustomization.yaml` are pure-generated from the
operator name plus the loaded code: they are overwritten on every run
and marked with a do-not-edit header. Customization happens in
`kustomization.yaml` and overlays outside this tree — e.g. the service
account deliberately has no namespace, so kustomize's `namespace:`
field decides where the operator is deployed.

### The operator name

Every generated resource name is anchored on the operator name —
roles are named `<name>-manager-role` (plus
`<name>-manager-role-<namespace>` for rules declared with an explicit
namespace). Resolution order:

1. `--name NAME`
2. `name` in the `[tool.chopf]` section of `pyproject.toml`
3. `name` in the `[project]` section of `pyproject.toml`, sanitized
   (PEP 508 names allow characters that are invalid in Kubernetes
   names: `my_operator` becomes `my-operator`)

If none is available the command fails with an error.

### The deployment image

Resolved in the same spirit as the name:

1. `--image IMAGE`
2. `image` in the `[tool.chopf]` section of `pyproject.toml`
3. Derived from `[project.urls] Repository` for the common forges
   (github.com becomes `ghcr.io/<owner>/<repo>`, gitlab.com becomes
   `registry.gitlab.com/<group>/<project>`)
4. `<name>:latest` — a placeholder to override via kustomize `images:`

`[tool.chopf]` in `pyproject.toml` carries the generation-time
settings and feature switches:

```toml
[tool.chopf]
name = "my-operator"        # optional, defaults to [project] name
image = "ghcr.io/acme/my-operator"  # optional, see resolution above
leader-election = true      # default; false drops the Lease rules and
                            # the --leader-election-id container arg
```
