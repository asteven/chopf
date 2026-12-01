# Custom resources, CRDs and RBAC

## Declaring a custom resource

Custom resources are declared as dataclasses with the `chopf.crd`
decorators:

```python
import datetime
from dataclasses import field
from typing import Annotated

from lightkube.models.core_v1 import PodTemplateSpec
from lightkube.models.meta_v1 import ObjectMeta

from chopf import crd


@crd.model
class ChaosPodSpec:
    """ChaosPodSpec defines the desired state of ChaosPod."""

    template: PodTemplateSpec
    lifetime: Annotated[int, 'pod lifetime in seconds'] = 20


@crd.subresource
class ChaosPodStatus:
    lastRun: datetime.datetime = None
    nextStop: datetime.datetime = None


@crd.resource(
    group='examples.chopf',
    version='v1alpha1',
    scope='Namespaced',
)
@crd.printcolumn('next stop', '.status.nextStop', format='date')
@crd.printcolumn('last run', '.status.lastRun', format='date')
class ChaosPod:
    """ChaosPod is the Schema for the chaospods API."""

    metadata: ObjectMeta
    spec: ChaosPodSpec
    status: ChaosPodStatus = field(default_factory=ChaosPodStatus)
```

Docstrings and `Annotated[..., 'description']` become the OpenAPI
schema descriptions. lightkube models (like `PodTemplateSpec`) can be
embedded directly.

Use lightkube's plain `ObjectMeta` for the `metadata` field — custom
resources behave exactly like built-in ones.

Note the metadata convention: objects *entering* chopf — everything the
informers and the client return — are normalized: `annotations`,
`labels`, `finalizers` and `ownerReferences` are usable empty
maps/lists instead of `None`, so handlers never have to guard before
mutating them. Objects you *construct* follow lightkube's defaults:
absent collections are `None` — pass them to the constructor
(`ObjectMeta(name=..., labels={...})`) when you need them.

Declaring the class registers it in the process-wide custom resource
registry — importing the module is enough, no cluster needed.

## Generating CRDs

```
chopf manifests --modules my.operator
kubectl apply -k config
```

This imports the given modules (registration happens at import time)
and writes the CRDs for all registered resources to `config/crd.yaml`.
See [chopf manifests](./cli.md#chopf-manifests).

A resource with a `status` class attribute declared via
`crd.subresource` gets the status subresource enabled, and the client's
`create()`/`update()` sync the status automatically when it changed.

A kind can be served in multiple versions (e.g. `v1alpha1` and `v1`),
with chopf's conversion webhook converting between them — see
[Multiple resource versions and conversion](./conversion.md).

## Dynamic CRD discovery

You don't have to tell the manager which custom resources exist in the
cluster. A built-in controller watches CRDs: when the CRD for a
registered resource appears, the resource becomes active — informers
start, controllers begin reconciling. When it disappears, everything
for that resource stops and its store is purged.

## RBAC

Minimal permissions (`get;list;watch`) are registered automatically for
every resource used with `chopf.controller()` / `chopf.informer()`.
Declare anything beyond that with `chopf.rbac` / `chopf.resource_rbac`:

```python
chopf.resource_rbac(Pod, verbs='get;list;watch;create;update;patch;delete')
chopf.resource_rbac(ChaosPod, subresources='status', verbs='get;update;patch')
```

Generate the roles:

```
chopf manifests --modules my.operator
kubectl apply -k config
```

The roles are written to `config/rbac/role.yaml`, together with the
service account and its binding. This works purely from import-time
registration and needs no cluster access.
