"""CRD version conversion (conversion webhook).

When a CRD serves multiple versions, the API server must convert
objects between the version clients ask for and the storage version.
For anything beyond a plain apiVersion rewrite (``strategy: None``)
it calls a webhook on the operator: this module is the chopf side of
that contract.

Users declare conversions on the non-storage (spoke) resource classes —
hub & spoke, like controller-runtime: the storage version is the hub
and knows nothing; every spoke knows how to convert itself:

    @crd.resource(group=..., version='v1alpha1', storage=False)
    class ChaosPod:
        def convert_to(self):
            \"\"\"Return the storage (hub) version of this object.\"\"\"
            ...

        @classmethod
        def convert_from(cls, hub):
            \"\"\"Return this version of the given storage (hub) object.\"\"\"
            ...

The handler is a pure function (``ConversionReview -> ConversionReview``)
so it is testable without any I/O; ``conversion_asgi`` wraps it in a
minimal ASGI app for the webhook server (chopf.webhook).
"""

import json
import logging

from .resources import custom_resource_registry

__all__ = [
    'ConversionError',
    'ConversionHandler',
    'conversion_asgi',
    'is_convertible',
    'registered',
]

log = logging.getLogger(__name__)

#: Path the webhook serves on; referenced by the generated CRD
#: clientConfig.
PATH = '/convert'

_REVIEW_API_VERSION = 'apiextensions.k8s.io/v1'


class ConversionError(Exception):
    pass


def is_convertible(resource_class):
    """A resource class with conversion methods (a spoke)."""
    return callable(getattr(resource_class, 'convert_to', None)) and callable(
        getattr(resource_class, 'convert_from', None)
    )


def registered(registry=None):
    """Whether any registered resource declares conversions — i.e. the
    operator must serve the conversion webhook."""
    registry = registry or custom_resource_registry
    return any(is_convertible(resource) for resource in registry.all_resources())


def crd_has_conversions(registry, crd):
    return any(is_convertible(resource) for resource in registry.get_resources(crd))


class ConversionHandler:
    """Converts objects between the registered versions of a CRD.

    Conversion always goes through the storage (hub) version — which is
    also how the API server routes it: spoke -> hub on write,
    hub -> spoke on read. Spoke -> spoke (only reachable when neither
    side is the storage version) chains through the hub.
    """

    def __init__(self, registry=None):
        self.registry = registry or custom_resource_registry

    def handle_review(self, review):
        """ConversionReview request dict -> ConversionReview response dict."""
        request = review.get('request')
        if request is None:
            raise ConversionError('ConversionReview contains no request')
        desired = request.get('desiredAPIVersion')
        converted = [self.convert(obj, desired) for obj in request.get('objects', [])]
        return {
            'apiVersion': _REVIEW_API_VERSION,
            'kind': 'ConversionReview',
            'response': {
                'uid': request.get('uid'),
                'convertedObjects': converted,
                'result': {'status': 'Success'},
            },
        }

    def convert(self, obj, desired_api_version):
        api_version = obj.get('apiVersion')
        kind = obj.get('kind')
        if api_version == desired_api_version:
            return obj
        try:
            source_class = self.registry.get_resource(api_version, kind)
            desired_class = self.registry.get_resource(desired_api_version, kind)
            hub_class = self.registry.get_storage_resource(source_class)
        except self.registry.ResourceNotFoundError as e:
            raise ConversionError(str(e)) from e
        for spoke in {source_class, desired_class} - {hub_class}:
            if not is_convertible(spoke):
                info = f'{desired_api_version}/{kind}'
                raise ConversionError(f'no conversion declared for {info}')

        source = source_class.from_dict(obj)
        if source_class is hub_class:
            result = desired_class.convert_from(source)
        elif desired_class is hub_class:
            result = source.convert_to()
        else:
            result = desired_class.convert_from(source.convert_to())

        converted = result.to_dict()
        converted['apiVersion'] = desired_api_version
        converted['kind'] = kind
        # The API server requires the converted object to keep the
        # source's identity; everything else in metadata is up to the
        # conversion.
        metadata = converted.get('metadata') or {}
        source_metadata = obj.get('metadata') or {}
        for field in ('name', 'namespace', 'uid'):
            metadata[field] = source_metadata.get(field)
        converted['metadata'] = metadata
        return converted


def _failure_review(review, message):
    request = (review or {}).get('request') or {}
    return {
        'apiVersion': _REVIEW_API_VERSION,
        'kind': 'ConversionReview',
        'response': {
            'uid': request.get('uid'),
            'result': {'status': 'Failure', 'message': message},
        },
    }


async def _respond(send, status, body, content_type=b'text/plain'):
    await send(
        {
            'type': 'http.response.start',
            'status': status,
            'headers': [(b'content-type', content_type)],
        }
    )
    await send({'type': 'http.response.body', 'body': body})


def conversion_asgi(registry=None):
    """A minimal raw ASGI app serving the conversion webhook.

    Kept free of any web framework on purpose: one route, one method,
    JSON in, JSON out.
    """
    handler = ConversionHandler(registry)

    async def app(scope, receive, send):
        if scope['type'] != 'http':
            return
        if scope['path'] != PATH:
            await _respond(send, 404, b'not found')
            return
        if scope['method'] != 'POST':
            await _respond(send, 405, b'method not allowed')
            return
        body = b''
        while True:
            message = await receive()
            if message['type'] == 'http.request':
                body += message.get('body', b'')
                if not message.get('more_body'):
                    break
        try:
            review = json.loads(body)
            response = handler.handle_review(review)
        except json.JSONDecodeError as e:
            log.warning('conversion: invalid request body: %s', e)
            await _respond(send, 400, b'invalid JSON body')
            return
        except ConversionError as e:
            log.warning('conversion failed: %s', e)
            response = _failure_review(review, str(e))
        except Exception:
            log.exception('conversion failed')
            response = _failure_review(review, 'internal conversion error')
        await _respond(
            send,
            200,
            json.dumps(response).encode(),
            content_type=b'application/json',
        )

    return app
