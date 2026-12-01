import json

import pytest
from lightkube.models.apiextensions_v1 import (
    CustomResourceDefinitionSpec,
    CustomResourceDefinitionVersion,
)
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.apiextensions_v1 import CustomResourceDefinition

from chopf import conversion, crd
from chopf.conversion import ConversionHandler, conversion_asgi
from chopf.resources.registry import CustomResourceRegistry, custom_resource_registry

GROUP = 'conversion.test.chopf'


@crd.model
class WidgetSpec:
    """v1alpha1 spec: the field was still called `color`."""

    color: str = 'red'


@crd.model
class WidgetSpecV1:
    """v1 spec: the field got renamed to `colour`."""

    colour: str = 'red'


@crd.resource(
    group=GROUP, version='v1', kind='Widget', scope='Namespaced', storage=True
)
class WidgetV1:
    metadata: ObjectMeta
    spec: WidgetSpecV1


@crd.resource(
    group=GROUP, version='v1alpha1', kind='Widget', scope='Namespaced', storage=False
)
class WidgetV1alpha1:
    metadata: ObjectMeta
    spec: WidgetSpec

    def convert_to(self):
        return WidgetV1(
            metadata=self.metadata,
            spec=WidgetSpecV1(colour=self.spec.color),
        )

    @classmethod
    def convert_from(cls, hub):
        return cls(
            metadata=hub.metadata,
            spec=WidgetSpec(color=hub.spec.colour),
        )


# A CRD serving two versions without conversions (strategy: None).
@crd.model
class ThingSpec:
    size: int = 1


@crd.resource(group=GROUP, version='v1', kind='Thing', scope='Namespaced', storage=True)
class ThingV1:
    metadata: ObjectMeta
    spec: ThingSpec


@crd.resource(
    group=GROUP, version='v1beta1', kind='Thing', scope='Namespaced', storage=False
)
class ThingV1beta1:
    metadata: ObjectMeta
    spec: ThingSpec


def _widget(api_version, **metadata):
    field = 'color' if api_version.endswith('v1alpha1') else 'colour'
    return {
        'apiVersion': f'{GROUP}/{api_version}',
        'kind': 'Widget',
        'metadata': {'name': 'w1', 'namespace': 'default', 'uid': 'u-1', **metadata},
        'spec': {field: 'blue'},
    }


def test_versions_of_one_kind_register_independently():
    # Both version classes live in this very module: the registry must
    # not conflate them (it used to key versions by module.ClassName).
    crd_obj = custom_resource_registry.get_crd(f'widgets.{GROUP}')
    versions = {v.name: v for v in crd_obj.spec.versions}
    assert versions['v1alpha1'].storage is False
    assert versions['v1'].storage is True


def test_convert_spoke_to_hub():
    handler = ConversionHandler()
    converted = handler.convert(_widget('v1alpha1'), f'{GROUP}/v1')

    assert converted['apiVersion'] == f'{GROUP}/v1'
    assert converted['kind'] == 'Widget'
    assert converted['spec'] == {'colour': 'blue'}


def test_convert_hub_to_spoke():
    handler = ConversionHandler()
    converted = handler.convert(_widget('v1'), f'{GROUP}/v1alpha1')

    assert converted['apiVersion'] == f'{GROUP}/v1alpha1'
    assert converted['spec'] == {'color': 'blue'}


def test_convert_preserves_object_identity():
    handler = ConversionHandler()
    converted = handler.convert(
        _widget('v1alpha1', resourceVersion='99'), f'{GROUP}/v1'
    )
    metadata = converted['metadata']
    assert metadata['name'] == 'w1'
    assert metadata['namespace'] == 'default'
    assert metadata['uid'] == 'u-1'


def test_convert_same_version_is_a_noop():
    handler = ConversionHandler()
    obj = _widget('v1')
    assert handler.convert(obj, f'{GROUP}/v1') is obj


def test_convert_without_declared_conversion_fails():
    handler = ConversionHandler()
    thing = {
        'apiVersion': f'{GROUP}/v1beta1',
        'kind': 'Thing',
        'metadata': {'name': 't1'},
        'spec': {'size': 2},
    }
    with pytest.raises(conversion.ConversionError, match='no conversion declared'):
        handler.convert(thing, f'{GROUP}/v1')


def test_convert_unknown_resource_fails():
    handler = ConversionHandler()
    obj = {'apiVersion': f'{GROUP}/v1', 'kind': 'Nope', 'metadata': {}}
    with pytest.raises(conversion.ConversionError, match='Could not find'):
        handler.convert(obj, f'{GROUP}/v1alpha1')


def test_handle_review_envelope():
    handler = ConversionHandler()
    review = {
        'apiVersion': 'apiextensions.k8s.io/v1',
        'kind': 'ConversionReview',
        'request': {
            'uid': 'review-1',
            'desiredAPIVersion': f'{GROUP}/v1',
            'objects': [_widget('v1alpha1'), _widget('v1alpha1')],
        },
    }
    response = handler.handle_review(review)

    assert response['apiVersion'] == 'apiextensions.k8s.io/v1'
    assert response['kind'] == 'ConversionReview'
    assert response['response']['uid'] == 'review-1'
    assert response['response']['result'] == {'status': 'Success'}
    # Same count and order.
    assert len(response['response']['convertedObjects']) == 2
    assert all(
        o['apiVersion'] == f'{GROUP}/v1'
        for o in response['response']['convertedObjects']
    )


def test_registered():
    assert conversion.registered() is True
    assert conversion.registered(CustomResourceRegistry()) is False


def test_crd_has_conversions():
    widgets = custom_resource_registry.get_crd(f'widgets.{GROUP}')
    things = custom_resource_registry.get_crd(f'things.{GROUP}')
    assert conversion.crd_has_conversions(custom_resource_registry, widgets)
    assert not conversion.crd_has_conversions(custom_resource_registry, things)


def test_exactly_one_storage_version_required():
    registry = CustomResourceRegistry()
    crd_obj = CustomResourceDefinition(
        metadata={'name': f'widgets.{GROUP}'},
        spec=CustomResourceDefinitionSpec(
            group=GROUP,
            names={'kind': 'Widget', 'plural': 'widgets'},
            scope='Namespaced',
            versions=[],
        ),
    )
    registry.add(crd_obj)
    for name in ('v1', 'v2'):
        version = CustomResourceDefinitionVersion(
            name=name, served=True, storage=True, subresources={}
        )
        crd_obj.spec.versions.append(version)
        registry.register_resource(crd_obj, version, WidgetV1)

    with pytest.raises(CustomResourceRegistry.InvalidCrdError, match='storage'):
        registry.all_crds()


async def _call_asgi(app, path='/convert', method='POST', body=b''):
    sent = []
    messages = [{'type': 'http.request', 'body': body, 'more_body': False}]

    async def receive():
        return messages.pop(0)

    async def send(message):
        sent.append(message)

    await app({'type': 'http', 'path': path, 'method': method}, receive, send)
    return sent


def _status_body(sent):
    status = sent[0]['status']
    body = b''.join(m.get('body', b'') for m in sent[1:])
    return status, body


@pytest.mark.anyio
async def test_asgi_roundtrip():
    app = conversion_asgi()
    review = {
        'request': {
            'uid': 'r1',
            'desiredAPIVersion': f'{GROUP}/v1',
            'objects': [_widget('v1alpha1')],
        }
    }
    sent = await _call_asgi(app, body=json.dumps(review).encode())
    status, body = _status_body(sent)

    assert status == 200
    response = json.loads(body)
    (converted,) = response['response']['convertedObjects']
    assert converted['spec'] == {'colour': 'blue'}


@pytest.mark.anyio
async def test_asgi_failure_review_on_conversion_error():
    app = conversion_asgi()
    review = {
        'request': {
            'uid': 'r2',
            'desiredAPIVersion': f'{GROUP}/v1',
            'objects': [{'apiVersion': f'{GROUP}/v1alpha1', 'kind': 'Nope'}],
        }
    }
    sent = await _call_asgi(app, body=json.dumps(review).encode())
    status, body = _status_body(sent)

    # Conversion failures are reported in the review, not via HTTP
    # status codes.
    assert status == 200
    response = json.loads(body)
    assert response['response']['uid'] == 'r2'
    assert response['response']['result']['status'] == 'Failure'


@pytest.mark.anyio
async def test_asgi_rejects_bad_requests():
    app = conversion_asgi()

    sent = await _call_asgi(app, path='/other')
    assert _status_body(sent)[0] == 404

    sent = await _call_asgi(app, method='GET')
    assert _status_body(sent)[0] == 405

    sent = await _call_asgi(app, body=b'{not json')
    assert _status_body(sent)[0] == 400
