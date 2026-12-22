"""Posting Kubernetes Events about resources.

Operators report what they do to a resource as Events, so users can
follow along with ``kubectl describe <resource>`` (the Events section)
and ``kubectl get events``. This module builds ``events.k8s.io/v1``
Event objects. The deprecated core/v1 compatibility fields
(``deprecatedSource``, ``deprecatedFirst/LastTimestamp``,
``deprecatedCount``) are deliberately NOT filled in: the API server
rejects them on create since ~k8s 1.3x ("firstTimestamp: needs to be
unset" ...). Modern kubectl renders the "From"/"Age" columns from
``reportingController``/``eventTime`` instead.

The RBAC for posting events is declared here at import time (like the
internal controllers do for their resources), so every generated
operator can post events without the user declaring anything.
"""

import datetime
import socket

from lightkube.models.core_v1 import ObjectReference
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.resources.events_v1 import Event

from .builder import resource_rbac
from .resources import identity

__all__ = [
    'build_event',
]

#: Event types known to kubernetes. Not enforced — the API is open to
#: future types — but these are the two that exist today.
EVENT_TYPES = ('Normal', 'Warning')

# client.event() posts events.k8s.io/v1 Events; every operator gets the
# matching rule in its generated manifests.
resource_rbac(Event, verbs='create')


def _metadata_field(obj, field):
    """Read an ObjectMeta field, dict-backed or attribute-based."""
    metadata = getattr(obj, 'metadata', None)
    if metadata is None:
        return None
    if isinstance(metadata, dict):
        return metadata.get(field)
    return getattr(metadata, field, None)


def object_reference(obj):
    """The ObjectReference identifying the object an event is about.

    Works for any lightkube model and for chopf's own resources:
    apiVersion/kind are read off the object, falling back to its
    registered api-info for locally constructed objects whose identity
    fields are not set yet.
    """
    api_version = getattr(obj, 'apiVersion', None)
    kind = getattr(obj, 'kind', None)
    if not api_version or not kind:
        info = identity.api_info(type(obj)).resource
        api_version = api_version or info.api_version
        kind = kind or info.kind
    return ObjectReference(
        apiVersion=api_version,
        kind=kind,
        name=_metadata_field(obj, 'name'),
        namespace=_metadata_field(obj, 'namespace'),
        resourceVersion=_metadata_field(obj, 'resourceVersion'),
        uid=_metadata_field(obj, 'uid'),
    )


def build_event(
    obj,
    type='Normal',
    reason='Updated',
    message=None,
    action=None,
    reporting_component='chopf',
    reporting_instance=None,
):
    """Build an Event reporting something about the given object."""
    if reporting_instance is None:
        reporting_instance = socket.gethostname()
    ref = object_reference(obj)
    name = ref.name
    now = datetime.datetime.now(datetime.UTC)
    return Event(
        metadata=ObjectMeta(
            namespace=ref.namespace,
            # Kubelet-style names "<object>-16a3f…"; NB: the trailing
            # separator must not be a dot - the API server validates
            # generateName as an RFC 1123 subdomain prefix.
            generateName=f'{name}-' if name else 'chopf-event-',
        ),
        eventTime=now,
        regarding=ref,
        type=type,
        reason=reason,
        note=message,
        # Machine-readable action taken regarding the object; the API
        # expects it non-empty for new events, so it defaults to the
        # reason.
        action=action or reason,
        reportingController=reporting_component,
        reportingInstance=reporting_instance,
    )
