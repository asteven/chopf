# chopf

A kubernetes controller runtime for python, loosely modeled after the
[controller-runtime implementation](https://book.kubebuilder.io/architecture).

- **Controllers** reconcile kubernetes resources, declared with a small
  decorator API. Async and sync reconcile functions are both supported.
- **Informers** keep local, indexed stores of kubernetes objects up to
  date and can be used standalone — chopf is useful as a cache library,
  not only for operators.
- **One binary, dynamic membership**: namespaces and custom resources
  are discovered and watched at runtime; CRDs and namespaces that come
  and go are picked up automatically.
- **Embeddable**: the machinery runs inside your own application (e.g. a
  web app) just as well as standalone.
- Built on [anyio](https://anyio.readthedocs.io/) (structured
  concurrency) and [lightkube](https://lightkube.readthedocs.io/).

The public API is three seams:

| Seam | What it's for |
|---|---|
| `chopf.controller(Resource)` | everything about reconciling a resource |
| `chopf.informer(Resource)` | everything about the shared informer for a resource: streams, transforms, tunables, indexers, store access |
| `chopf.manager` | running the operator, runtime control, embedding |

Everything a user needs is exported from the top-level `chopf` package.


## Example

The codebase includes an [example controller](./examples/chaospod/) which is modeled after the
[ChaosPod example in the golang controller-runtime](https://github.com/kubernetes-sigs/controller-runtime/tree/main/examples/crd).

Generate the manifests (CRD, RBAC, service account, deployment) and add them to kubernetes:

```
uv run chopf manifests --modules examples.chaospod --output-dir /tmp/chaospod-config
# Only need the CRD when running locally.
kubectl apply -f /tmp/chaospod-config/crd.yaml
```

Run the controller:

```
uv run chopf -v run --modules examples.chaospod
```

Create a ChaosPod resource:

```
(
cat << DONE
apiVersion: examples.chopf/v1alpha1
kind: ChaosPod
metadata:
  name: chaos-pod
  namespace: default
spec:
  template:
    metadata:
      name: not-used
    spec:
      containers:
      - image: gcr.io/google-samples/hello-app:1.0
        name: hello-app
        ports:
        - containerPort: 8080
DONE
) | kubectl apply -f -
```

Check the ChaosPod resource:

```
% kubectl get chaospod
NAME        LAST RUN               NEXT STOP
chaos-pod   2025-06-28T20:46:15Z   2025-06-28T20:46:20Z
%
```

Watch the chaos-pod Pod being started and stopped:

```
% kubectl get --watch pod chaos-pod
NAME        READY   STATUS    RESTARTS   AGE
chaos-pod   1/1     Running   0          7s
chaos-pod   1/1     Terminating   0          21s
...
```


## Documentation

- [Concepts and architecture](./docs/index.md)
- [Controllers](./docs/controllers.md)
- [Informers and stores](./docs/informers.md)
- [Custom resources, CRDs and RBAC](./docs/resources.md)
- [The manager: running, runtime control, embedding](./docs/embedding.md)
- [CLI reference](./docs/cli.md)

More runnable examples live in [./examples](./examples/).
