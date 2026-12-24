import functools
import logging
from datetime import datetime, timezone, date
from decimal import Decimal
from enum import Enum
from typing import (
    Any,
    Dict,
    List,
    Literal,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    SupportsRound,
    Tuple,
)
from unittest.mock import patch
from uuid import UUID

import pytest
from dataclasses import dataclass, field
import dateutil.parser

import lightbus.utilities.casting
from lightbus.utilities.casting import cast_to_signature, cast_to_hint
from lightbus.utilities.frozendict import frozendict

pytestmark = pytest.mark.unit


def test_cast_to_signature_simple():
    def fn(a: int, b: str, c):
        pass

    obj = object()
    casted = cast_to_signature(callable=fn, parameters={"a": "1", "b": 2, "c": obj})
    assert casted == {"a": 1, "b": "2", "c": obj}


def test_cast_to_signature_wrapped():
    def fn(a: int, b: str, c):
        pass

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        pass

    obj = object()
    casted = cast_to_signature(callable=wrapper, parameters={"a": "1", "b": 2, "c": obj})
    assert casted == {"a": 1, "b": "2", "c": obj}


def test_cast_to_signature_no_annotations():
    def fn(a, b, c):
        pass

    obj = object()
    casted = cast_to_signature(callable=fn, parameters={"a": "1", "b": 2, "c": obj})
    # Values untouched
    assert casted == {"a": "1", "b": 2, "c": obj}


def UTC(args):
    pass


@patch("lightbus.utilities.casting.iso_datetime_parser", datetime.fromisoformat)
def test_date_parsing_using_builtin_fromisoformat():
    # Can manage parsing of strictly correct ISO formats
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", datetime), datetime)
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", date), date)


@patch("lightbus.utilities.casting.iso_datetime_parser", dateutil.parser.parse)
def test_date_parsing_using_dateutil_library():
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", datetime), datetime)
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", date), date)
    # The dateutil lib also successfully parses less strictly formatted dates
    assert isinstance(cast_to_hint("2020-01-01 00:00", datetime), datetime)
    assert isinstance(cast_to_hint("2020-01-01 00:00", date), date)
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", datetime), datetime)
    assert isinstance(cast_to_hint("2050-09-12T00:00:00+00:00", date), date)


class SimpleNamedTuple(NamedTuple):
    a: str
    b: int


@dataclass
class SimpleDataclass:
    a: str
    b: int


class ExampleEnum(Enum):
    foo: str = "a"
    bar: str = "b"


class ComplexNamedTuple(NamedTuple):
    val: SimpleNamedTuple


@dataclass
class ComplexDataclass:
    val: SimpleDataclass


@dataclass
class DataclassWithMethod:
    a: str
    b: int

    def bar(self):
        pass


class NamedTupleWithMapping(NamedTuple):
    a: dict
    b: Mapping
    c: Mapping[str, int]


@dataclass
class DataclassWithMapping:
    a: dict
    b: Mapping
    c: Mapping[str, int]


class NamedTupleWithMappingToNamedTuple(NamedTuple):
    a: Mapping[str, SimpleNamedTuple]


@dataclass
class DataclassWithMappingToDataclass:
    a: Mapping[str, SimpleDataclass]


@dataclass
class DataclassWithNoneDefault:
    a: SimpleDataclass = None


@dataclass
class DataclassWithChildNoneDefault:
    z: DataclassWithNoneDefault


class CustomClass:
    pass


class CustomClassWithMagicMethod:
    value: str = "123"

    @classmethod
    def __from_bus__(cls, data):
        o = cls()
        o.value = data["value"]
        return o


class CustomClassWithMagicMethodNonMapping:
    value: str

    @classmethod
    def __from_bus__(cls, data: str):
        o = cls()
        o.value = data
        return o


class NamedTupleWithMappingToCustomObject(NamedTuple):
    a: Mapping[str, CustomClassWithMagicMethod]


@dataclass
class DataclassWithMappingToCustomObject:
    a: Mapping[str, CustomClassWithMagicMethod]


@dataclass
class NamedTupleWithMappingToNestedTuple:
    a: List[Tuple[str, int]] = tuple()


@pytest.mark.parametrize(
    "test_input,hint,expected",
    [
        (1, int, 1),
        ("1", int, 1),
        (1.23, float, 1.23),
        ("1.23", float, 1.23),
        (True, bool, True),
        ("1", bool, True),
        ("", bool, False),
        (None, int, None),
        ("a", str, "a"),
        ("YWJjAA==", bytes, b"abc\0"),
        (1, str, "1"),
        ("1.23", Decimal, Decimal("1.23")),
        ("(1+2j)", complex, complex("(1+2j)")),
        ({"a": 1}, frozendict, frozendict(a=1)),
        (
            "abf4ddeb-fb9c-44c5-b865-012ba7787469",
            UUID,
            UUID("abf4ddeb-fb9c-44c5-b865-012ba7787469"),
        ),
        ({"a": 1, "b": "2"}, SimpleNamedTuple, SimpleNamedTuple(a="1", b=2)),
        ({"a": 1, "b": "2"}, SimpleDataclass, SimpleDataclass(a="1", b=2)),
        ({"a": 1, "b": "2"}, DataclassWithMethod, DataclassWithMethod(a="1", b=2)),
        (
            {"val": {"a": 1, "b": "2"}},
            ComplexNamedTuple,
            ComplexNamedTuple(val=SimpleNamedTuple(a="1", b=2)),
        ),
        (
            {"val": {"a": 1, "b": "2"}},
            ComplexDataclass,
            ComplexDataclass(val=SimpleDataclass(a="1", b=2)),
        ),
        (
            "2018-06-05T10:48:12.792937+00:00",
            datetime,
            datetime(2018, 6, 5, 10, 48, 12, 792_937, tzinfo=timezone.utc),
        ),
        ("2018-06-05", date, date(2018, 6, 5)),
        ("123", Any, "123"),
        ("123", Optional[int], 123),
        (None, Optional[int], None),
        (["1", 2], list, ["1", 2]),
        (["1", 2], List, ["1", 2]),
        (["1", 2], List[int], [1, 2]),
        (["1", 2], set, {"1", 2}),
        (["1", 2], Set, {"1", 2}),
        (["1", 2], Set[int], {1, 2}),
        (["1", 2], Tuple, ("1", 2)),
        (["1", "a", "2"], Tuple[int, str, int], (1, "a", 2)),
        (
            {"a": [["a", "1"], ["b", 2]]},
            NamedTupleWithMappingToNestedTuple,
            NamedTupleWithMappingToNestedTuple(a=[("a", 1), ("b", 2)]),
        ),
        ("a", ExampleEnum, ExampleEnum.foo),
        (
            {"a": {"z": 1}, "b": {"z": 1}, "c": {"z": 1}},
            NamedTupleWithMapping,
            NamedTupleWithMapping(a={"z": 1}, b={"z": 1}, c={"z": 1}),
        ),
        (
            {"a": {"z": 1}, "b": {"z": 1}, "c": {"z": 1}},
            DataclassWithMapping,
            DataclassWithMapping(a={"z": 1}, b={"z": 1}, c={"z": 1}),
        ),
        (
            {"a": {"foo": {"a": 1, "b": "2"}}},
            NamedTupleWithMappingToNamedTuple,
            NamedTupleWithMappingToNamedTuple(a={"foo": SimpleNamedTuple(a="1", b=2)}),
        ),
        (
            {"a": {"foo": {"a": 1, "b": "2"}}},
            DataclassWithMappingToDataclass,
            DataclassWithMappingToDataclass(a={"foo": SimpleDataclass(a="1", b=2)}),
        ),
        ({"a": None}, DataclassWithNoneDefault, DataclassWithNoneDefault(a=None)),
        (
            {"z": {"a": None}},
            DataclassWithChildNoneDefault,
            DataclassWithChildNoneDefault(DataclassWithNoneDefault(a=None)),
        ),
    ],
    ids=[
        "int_same",
        "int_cast",
        "float_same",
        "float_cast",
        "bool_same",
        "bool_cast_true",
        "bool_cast_false",
        "none",
        "str_same",
        "bytes",
        "str_cast",
        "decimal",
        "complex",
        "frozendict",
        "uuid",
        "nametuple",
        "dataclass",
        "dataclass_with_method",
        "complex_namedtuple",
        "complex_dataclass",
        "datetime",
        "date",
        "str_any",
        "optional_int_present",
        "optional_int_none",
        "list_builtin",
        "list_generic_untyped",
        "list_generic_typed",
        "set_builtin",
        "set_generic_untyped",
        "set_generic_typed",
        "tuple_generic_untyped",
        "tuple_generic_typed",
        "tuple_generic_nested_typed",
        "enum",
        "nametuple_with_mapping",
        "dataclass_with_mapping",
        "namedtuple_with_mapping_to_namedtuple",
        "dataclass_with_mapping_to_dataclass",
        "dataclass_with_none_default",
        "dataclass_with_child_none_default",
    ],
)
def test_cast_to_hit(test_input, hint, expected, caplog):
    with caplog.at_level(logging.WARNING, logger=""):
        casted = cast_to_hint(value=test_input, hint=hint)
    assert casted == expected

    # Check there were no warnings
    assert not caplog.records, "\n".join(r.message for r in caplog.records)


@pytest.mark.parametrize(
    "test_input,hint,expected",
    [
        ("a", int, "a"),
        ("a", float, "a"),
        (True, list, True),
        (True, tuple, True),
        (True, dict, True),
        (True, set, True),
        (True, datetime, True),
        # Custom classes not supported, so the hint is ignored
        ("a", CustomClass, "a"),
        (["1", 2], SupportsRound, ["1", 2]),
        ("x", ExampleEnum, "x"),
        (True, List[int], True),
        (True, Set[int], True),
        (True, Tuple[int, str, int], True),
    ],
    ids=[
        "str_int",
        "str_float",
        "bool_list",
        "bool_tuple",
        "bool_dict",
        "bool_set",
        "bool_datetime",
        "custom_class",
        "unsupported_generic",
        "enum_bad_value",
        "list_generic_typed_weird_input",
        "set_generic_typed_weird_input",
        "tuple_generic_nested_typed_weird_input",
    ],
)
def test_cast_to_annotation_with_warnings(test_input, hint, expected, caplog):
    with caplog.at_level(logging.WARNING, logger=""):
        casted = cast_to_hint(value=test_input, hint=hint)
        assert casted == expected

        # Check there were some warnings
        assert caplog.records


def test_cast_to_annotation_custom_class_with_magic_method():
    casted = cast_to_hint(value={"value": "abc"}, hint=CustomClassWithMagicMethod)
    assert isinstance(casted, CustomClassWithMagicMethod)
    assert casted.value == "abc"


def test_cast_to_annotation_custom_class_with_magic_method_on_mapping():
    casted = cast_to_hint({"a": {"b": {"value": "abc"}}}, hint=NamedTupleWithMappingToCustomObject)
    assert isinstance(casted, NamedTupleWithMappingToCustomObject)
    assert isinstance(casted.a, Mapping)
    assert isinstance(casted.a["b"], CustomClassWithMagicMethod)
    assert casted.a["b"].value == "abc"


def test_cast_to_annotation_custom_class_with_magic_method_non_mapping():
    casted = cast_to_hint(value="abc", hint=CustomClassWithMagicMethodNonMapping)
    assert isinstance(casted, CustomClassWithMagicMethodNonMapping)
    assert casted.value == "abc"


@dataclass
class DataclassWithDict:
    prices: Dict[str, int] = None


@dataclass
class DataclassWithComputedField:
    a: int
    b: int = field(init=False, default=5)


@pytest.mark.parametrize(
    "value,hint,expected",
    [
        (["1", "2", "3"], Tuple[int, ...], (1, 2, 3)),
        (["1", "2", "3"], Tuple[int, int], (1, 2, "3")),
        ({"prices": None}, DataclassWithDict, DataclassWithDict(prices=None)),
        ({"a": "1", "b": 5}, DataclassWithComputedField, DataclassWithComputedField(a=1)),
        ({"a": "1"}, Dict[str, int], {"a": "1"}),
        (["1"], Sequence[int], ["1"]),
        ("a", Literal["a", "b"], "a"),
    ],
)
def test_cast_to_hint_without_warning(value, hint, expected, caplog):
    assert cast_to_hint(value, hint) == expected
    assert not caplog.records


@pytest.mark.parametrize("value,hint", [("next week", datetime), ("", datetime), ("a", bytes)])
def test_cast_to_hint_falls_back_to_the_value(value, hint, caplog):
    assert cast_to_hint(value, hint) == value
    assert "Failed to cast" in caplog.text


class CallableObject:
    def __call__(self, a: int, b):
        pass


class Descriptor(CallableObject):
    def __get__(self, instance, owner):
        return self


class Decorator:
    def __init__(self, fn):
        functools.update_wrapper(self, fn)
        self.fn = fn

    def __call__(self, *args, **kwargs):
        return self.fn(*args, **kwargs)


@Decorator
def decorated_by_a_class(a: int, b):
    pass


@pytest.mark.parametrize(
    "function",
    [
        functools.partial(CallableObject().__call__, b=1),
        CallableObject(),
        decorated_by_a_class,
        Descriptor(),
    ],
    ids=["partial", "object", "decorated", "descriptor"],
)
def test_cast_to_signature_of_objects(function):
    assert cast_to_signature({"a": "1", "b": "2"}, function) == {"a": 1, "b": "2"}


def test_cast_to_signature_with_unknown_names(caplog):
    def fn(event: "OnlyForTypeCheckers", a: "int", b: "List[OnlyForTypeCheckers]"):  # noqa: F821
        pass

    assert cast_to_signature({"a": "1"}, fn) == {"a": 1}
    assert not caplog.records
    assert cast_to_signature({"a": "1", "b": ["2"]}, fn) == {"a": 1, "b": ["2"]}
    assert "Cannot resolve the type hint of parameter 'b'" in caplog.text
