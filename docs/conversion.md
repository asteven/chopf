# Multiple resource versions and conversion

A CRD can serve several versions of a kind at once (e.g. `v1alpha1`
and `v1`). Exactly one of them is the *storage version* — what etcd
persists — and the API server converts between the storage version and
whatever version a client asks for.

## Declaring versions

Declare each version as its own class — typically one module per
version — with the same group and kind:

```python
# api/v1/chaospod.py
@crd.resource(group='examples.chopf', version='v1', scope='Namespaced',
              served=True, storage=True)
class ChaosPod:
    metadata: ObjectMeta
    spec: ChaosPodSpec      # spec.lifetimeSeconds
```

```python
# api/v1alpha1/chaospod.py
@crd.resource(group='examples.chopf', version='v1alpha1', scope='Namespaced',
              served=True, storage=False)
class ChaosPod:
    metadata: ObjectMeta
    spec: ChaosPodSpec      # spec.lifetime
```

Both versions land in one generated CRD with their own schemas and
printer columns. Exactly one version must be marked `storage=True` —
`chopf manifests` fails otherwise.

## `strategy: None` — no code at all

If the versions' schemas are compatible (fields only added, nothing
renamed or retyped), the API server's default `None` conversion —
rewriting `apiVersion` and nothing else — is enough and no webhook is
involved.

## `strategy: Webhook` — declaring conversions

If a field was renamed or reshaped, the *spoke* (every non-storage
version) declares how to convert itself to and from the storage
version (the *hub* — the hub itself declares nothing):

```python
# api/v1alpha1/chaospod.py
from api.v1 import ChaosPod as ChaosPodV1
from api.v1 import ChaosPodSpec as ChaosPodSpecV1

@crd.resource(group='examples.chopf', version='v1alpha1', storage=False, ...)
class ChaosPod:
    def convert_to(self):
        """Return the storage (hub) version of this object."""
        return ChaosPodV1(
            metadata=self.metadata,
            spec=ChaosPodSpecV1(lifetimeSeconds=self.spec.lifetime, ...),
        )

    @classmethod
    def convert_from(cls, hub):
        """Return this version of the given storage (hub) object."""
        return cls(
            metadata=hub.metadata,
            spec=ChaosPodSpec(lifetime=hub.spec.lifetimeSeconds, ...),
        )
```

The conversion must keep the object's identity: `metadata.name`,
`namespace` and `uid` are forced to the source object's values
regardless of what the conversion sets (the API server enforces this).

Conversions are plain methods — unit-test them like any other code.
Converting between two spokes chains through the hub.

## What chopf does with that

Once any registered resource declares conversions:

- **`chopf manifests`** sets `spec.conversion` on the affected CRDs
  pointing at the operator's webhook endpoint, and additionally
  generates `webhook.yaml`: the Service the API server calls plus
  [cert-manager](https://cert-manager.io/) resources (a self-signed
  Issuer and a Certificate) that provision the serving certificate.
  The deployment gets the webhook port (9443) and the certificate
  volume mounted at `/tmp/k8s-webhook-server/serving-certs`.
  The CRD's `caBundle` is filled in the cluster by cert-manager's
  cainjector (`cert-manager.io/inject-ca-from` annotation) — so
  **cert-manager must be installed in the cluster**.
- **At runtime** the manager serves the webhook over HTTPS on
  port 9443 (`POST /convert`) whenever registered resources declare
  conversions. Every replica serves it — conversion is stateless, so
  it is not leader-gated. Without TLS certificates at the mount path
  the operator fails to start with a clear error.

`kustomization.yaml` is scaffolded once and then yours. When
conversions are registered it carries a kustomize `replacements:`
block (the kubebuilder pattern): the CRD's clientConfig, the
cainjector annotation and the certificate's dnsNames all source their
namespace from the webhook Service — so **the `namespace:` setting in
the kustomization is the single source of truth** and everything
adapts to it automatically. When you add conversions to an existing
operator, `chopf manifests` prints the block to add.

Note the replacements read the Service's namespace *after* the
`namespace:` transformer ran — this only holds in the kustomization
that sets `namespace:` itself. If you set the namespace in an overlay
referencing `config/` as a base, the values are already frozen to the
base's namespace.

## Current limitations

- **Certificate rotation**: cert-manager rotates the serving
  certificate without restarting the pod; the webhook picks up new
  certificates only on restart.
- The webhook port and certificate directory default to
  `9443` and `/tmp/k8s-webhook-server/serving-certs`; override via
  `chopf.manager.webhook_port` / `chopf.manager.webhook_cert_dir`.
