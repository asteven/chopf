"""Characterization tests for openAPIV3Schema generation (schema.py).

Seam under test: get_schema(dc) — the function CRD generation relies on.
These pin current behavior so CRD/schema work can be refactored safely.
"""

import datetime
import enum
import typing
from dataclasses import dataclass, field
from typing import Annotated, Literal

import pytest
from lightkube.models.meta_v1 import ObjectMeta
from lightkube.models.util_intstr import IntOrString

from chopf import crd
from chopf.resources import GenericStruct
from chopf.resources.schema import InvalidCrdError, get_schema


@dataclass
class Inner:
    """An inner model."""

    x: int
    y: str = 'a'


@dataclass
class Outer:
    name: str
    inner: Inner
    count: int = 3


class Color(enum.Enum):
    RED = 'red'
    BLUE = 'blue'


def prop(schema, name):
    return schema['properties'][name]


def test_simple_fields():
    schema = get_schema(Outer)

    assert schema['type'] == 'object'
    assert schema['title'] == 'Outer'
    assert schema['required'] == ['name', 'inner']
    assert prop(schema, 'name') == {'type': 'string'}
    assert prop(schema, 'count') == {'type': 'integer', 'default': 3}


def test_nested_dataclass_is_inlined():
    schema = get_schema(Outer)

    inner = prop(schema, 'inner')
    assert inner['type'] == 'object'
    assert inner['title'] == 'Inner'
    # Docstring becomes the description for non-lightkube models.
    assert inner['description'] == 'An inner model.'
    assert inner['properties']['x'] == {'type': 'integer'}
    assert inner['properties']['y'] == {'type': 'string', 'default': 'a'}
    assert inner['required'] == ['x']
    # Definitions are dereferenced and removed.
    assert '$defs' not in schema
    assert 'definitions' not in schema


def test_metadata_property_is_reduced_to_plain_object():
    schema = get_schema(Outer)

    # get_schema always rewrites metadata, even if not present as field.
    @dataclass
    class WithMeta:
        metadata: ObjectMeta
        spec: dict = None

    schema = get_schema(WithMeta)
    assert prop(schema, 'metadata') == {'type': 'object'}


def test_field_types():
    @dataclass
    class Types:
        s: str = ''
        b: bool = False
        i: int = 0
        f: float = 0.0
        maybe: int | None = None
        lit: Literal['a', 'b'] = 'a'
        dt: datetime.datetime = None
        d: datetime.date = None
        items: list[int] = field(default_factory=list)
        mapping: dict[str, int] = field(default_factory=dict)
        tags: set[str] = field(default_factory=set)
        pair: tuple[int, str] = (0, '')
        color: Color = Color.RED
        quantity: IntOrString = 0

    schema = get_schema(Types)
    props = schema['properties']

    assert props['s'] == {'type': 'string', 'default': ''}
    assert props['b'] == {'type': 'boolean', 'default': False}
    assert props['i'] == {'type': 'integer', 'default': 0}
    assert props['f'] == {'type': 'number', 'default': 0.0}
    assert props['maybe'] == {'type': 'integer'}
    assert props['lit'] == {'type': 'string', 'enum': ['a', 'b'], 'default': 'a'}
    assert props['dt'] == {'type': 'string', 'format': 'date-time'}
    assert props['d'] == {'type': 'string', 'format': 'date'}
    assert props['items'] == {
        'type': 'array',
        'items': {'type': 'integer'},
        'default': [],
    }
    assert props['mapping'] == {
        'type': 'object',
        'additionalProperties': {'type': 'integer'},
        'default': {},
    }
    assert props['tags'] == {
        'type': 'array',
        'items': {'type': 'string'},
        'uniqueItems': True,
        'default': [],
    }
    assert props['pair']['type'] == 'array'
    assert props['pair']['prefixItems'] == [{'type': 'integer'}, {'type': 'string'}]
    assert props['pair']['default'] == [0, '']
    # msgspec.json.schema emits enum values sorted; order is irrelevant
    # to kubernetes. The type is inferred from the enum values.
    assert props['color'] == {
        'title': 'Color',
        'type': 'string',
        'enum': ['blue', 'red'],
        'default': 'red',
    }
    # IntOrString is always treated as int.
    assert props['quantity'] == {'type': 'integer', 'default': 0}
    # Everything has a default: nothing is required.
    assert 'required' not in schema


def test_annotated_description():
    @dataclass
    class AnnotatedModel:
        lifetime: Annotated[int, 'pod lifetime in seconds'] = 20

    schema = get_schema(AnnotatedModel)
    assert prop(schema, 'lifetime') == {
        'type': 'integer',
        'default': 20,
        'description': 'pod lifetime in seconds',
    }


def test_schema_config_annotation():
    @dataclass
    class Configured:
        x: int = 0

        class SchemaConfig:
            from chopf.resources.schema import SchemaAnnotation

            annotation = SchemaAnnotation(description='custom description')

    schema = get_schema(Configured)
    assert schema['description'] == 'custom description'


def test_generic_struct_is_plain_object():
    @dataclass
    class WithStruct:
        data: GenericStruct = None

    schema = get_schema(WithStruct)
    assert prop(schema, 'data') == {'type': 'object'}


def test_resource_end_to_end():
    @crd.resource(group='schema-tests.chopf', version='v1', scope='Namespaced')
    class Thing:
        """A test thing."""

        metadata: ObjectMeta
        spec: Inner

    schema = get_schema(Thing)

    assert schema['description'] == 'A test thing.'
    assert prop(schema, 'metadata') == {'type': 'object'}
    spec = prop(schema, 'spec')
    assert spec['type'] == 'object'
    assert spec['properties']['x'] == {'type': 'integer'}
    assert schema['required'] == ['metadata', 'spec']


class Phase(str, enum.Enum):
    PENDING = 'Pending'
    BOUND = 'Bound'
    LOST = 'Lost'


def test_str_enum_gets_string_type_and_default():
    """str-enums (the usual phase pattern) map to type: string; the
    default survives $ref inlining."""

    @dataclass
    class WithPhase:
        phase: Phase = Phase.PENDING

    schema = get_schema(WithPhase)
    assert prop(schema, 'phase') == {
        'title': 'Phase',
        'type': 'string',
        'enum': ['Bound', 'Lost', 'Pending'],
        'default': 'Pending',
    }


def test_mixed_type_enum_is_rejected():
    """Mixed-type enum values have no single JSON type; kubernetes could
    not validate them, so generation must fail loudly."""

    class Mixed(enum.Enum):
        A = 'a'
        B = 1

    @dataclass
    class WithMixed:
        m: Mixed = Mixed.A

    with pytest.raises(InvalidCrdError, match='all str or all int'):
        get_schema(WithMixed)


def test_unschematizable_field_is_rejected():
    """A field msgspec cannot map (Any -> typeless {}) must fail at
    generation time, not when the API server rejects the CRD."""

    @dataclass
    class WithAny:
        anything: typing.Any = None

    with pytest.raises(InvalidCrdError, match='cannot derive a JSON schema type'):
        get_schema(WithAny)
