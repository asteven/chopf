from lightkube.models.apiextensions_v1 import (
    CustomResourceDefinitionVersion,
)
from lightkube.resources.apiextensions_v1 import (
    CustomResourceDefinition,
)

from . import identity
from .schema import get_schema


class ResourceNotFoundError(Exception):
    pass


class InvalidCrdError(Exception):
    pass


class ResourceVersionNotFoundError(Exception):
    pass


def _crd_name(crd: CustomResourceDefinition) -> str:
    # metadata is a dict for decorator-created CRDs, ObjectMeta for
    # CRDs coming from the API server.
    if isinstance(crd.metadata, dict):
        return crd.metadata.get('name')
    return crd.metadata.name


class CustomResourceRegistry:
    ResourceNotFoundError = ResourceNotFoundError
    ResourceVersionNotFoundError = ResourceVersionNotFoundError
    InvalidCrdError = InvalidCrdError

    def __init__(self):
        self._crds = {}
        self._versions = {}
        self._resources = {}

    def add(self, crd: CustomResourceDefinition):
        crd_name = _crd_name(crd)
        self._crds[crd_name] = crd

    def __contains__(self, crd: CustomResourceDefinition):
        crd_name = _crd_name(crd)
        return crd_name in self._crds

    def get_resources(self, crd: CustomResourceDefinition):
        crd_name = _crd_name(crd)
        return self._resources[crd_name].values()

    def register_resource(
        self,
        crd: CustomResourceDefinition,
        version: CustomResourceDefinitionVersion,
        resource_class: type,
    ):
        crd_name = _crd_name(crd)
        if crd_name not in self._resources:
            self._resources[crd_name] = {}
        self._resources[crd_name][version.name] = resource_class

    def get_crd_version(self, resource_class: type) -> CustomResourceDefinitionVersion:
        # As a resource class represents a specific version of a resource
        # we store them keyed by the class object itself: two versions of
        # the same kind share module and class name (ChaosPod in
        # api/v1alpha1 and api/v1), so string keys collide.
        try:
            crd_version = self._versions[resource_class]
        except KeyError:
            crd_version = CustomResourceDefinitionVersion(
                name=None,
                served=None,
                storage=None,
                additionalPrinterColumns=[],
                subresources={},
            )
            self._versions[resource_class] = crd_version
        return crd_version

    def adopt_crd_version(self, model_class, resource_class):
        """Move a pending version entry from a user model to its generated
        resource class. Decorators below @resource (e.g. @printcolumn) run
        on the plain model class, before the resource struct exists."""
        crd_version = self._versions.pop(model_class, None)
        if crd_version is None:
            return self.get_crd_version(resource_class)
        self._versions[resource_class] = crd_version
        return crd_version

    def all_resources(self):
        """All registered resource classes, across all CRDs and versions."""
        for resources in self._resources.values():
            yield from resources.values()

    def get_resource(self, api_version: str, kind: str) -> type:
        """The registered resource class for e.g. 'example.com/v1' + kind."""
        for resource in self.all_resources():
            info = identity.api_info(resource).resource
            if info.api_version == api_version and info.kind == kind:
                return resource
        raise ResourceNotFoundError(
            f'Could not find custom resource for: {api_version}/{kind}'
        )

    def get_storage_resource(self, resource_class: type) -> type:
        """The resource class of the CRD's storage version."""
        crd = self.get_crd(resource_class)
        crd_name = _crd_name(crd)
        for version in crd.spec.versions:
            if version.storage:
                return self._resources[crd_name][version.name]
        raise ResourceNotFoundError(f'No storage version found for: {crd_name}')

    def get_crd(self, resource_class_or_name: str | type) -> CustomResourceDefinition:
        if isinstance(resource_class_or_name, str):
            name = resource_class_or_name
        else:
            info = identity.api_info(resource_class_or_name)
            name = f'{info.plural}.{info.resource.group}'
        try:
            return self._crds[name]
        except KeyError as e:
            msg = f'Could not find custom resource definiton for: {name}'
            raise ResourceNotFoundError(msg) from e

    def all_crds(self) -> list[CustomResourceDefinition]:
        crds = []
        for name, crd in self._crds.items():
            storage_versions = []
            for version in crd.spec.versions:
                resource = self._resources[name][version.name]
                schema = get_schema(resource)
                version.schema = {'openAPIV3Schema': schema}
                if version.storage:
                    storage_versions.append(version.name)
            if len(storage_versions) != 1:
                raise InvalidCrdError(
                    f'{name} must have exactly one storage version, '
                    f'got: {storage_versions or None}'
                )
            crds.append(crd)
        return crds


custom_resource_registry = CustomResourceRegistry()
