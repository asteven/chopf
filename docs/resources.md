# Custom resources, CRDs and RBAC

## Declaring a custom resource

Custom resources are declared as dataclasses with the `chopf.crd`
decorators:

```python
import datetime
from dataclasses import field
from typing import Annotated

from lightkube.models.core_v1 import PodTemplateSpec

from chopf import ObjectMeta, crd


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

`chopf.ObjectMeta` is a lightkube `ObjectMeta` with usable defaults:
`annotations`, `labels`, `finalizers` and `ownerReferences` default to
empty maps/lists instead of `None`, so handlers never have to guard
before mutating them. (The same normalization is applied to every
object that passes through the runtime, whatever model class it has.)

Declaring the class registers it in the process-wide custom resource
registry — importing the module is enough, no cluster needed.

## Generating CRDs

```
chopf crd --modules my.operator > crds.yaml
kubectl apply -f crds.yaml
```

This imports the given modules (registration happens at import time)
and prints the CRDs for all registered resources as YAML.

A resource with a `status` class attribute declared via
`crd.subresource` gets the status subresource enabled, and the client's
`create()`/`update()` sync the status automatically when it changed.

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
chopf rbac --modules my.operator > rbac.yaml
kubectl apply -f rbac.yaml
```

Like `chopf crd`, this works purely from import-time registration and
needs no cluster access.
