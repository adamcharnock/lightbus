# The opposite of deforming. See lightbus.utilities.deforming
import datetime
import inspect
import logging
import sys
from functools import partial
from itertools import chain, repeat
from types import SimpleNamespace, WrapperDescriptorType
from decimal import Decimal
from enum import Enum
from typing import Mapping, Type, get_type_hints, Union, TypeVar, Callable, Any, Literal, Sequence
from base64 import b64decode
from uuid import UUID

from lightbus.utilities.frozendict import frozendict
from lightbus.utilities.type_checks import (
    type_is_namedtuple,
    type_is_dataclass,
    is_optional,
    isinstance_safe,
    parse_hint,
    issubclass_safe,
)

try:
    from dateutil.parser import parse as dateutil_parse
except ImportError:
    dateutil_parse = None

is_callable = callable

# Prefer dateutil if available is it is more robust than the
# built-in datetime.fromisoformat(). For example, it will parse
# timezones from either +0000 or the (correct) +00:00
iso_datetime_parser = dateutil_parse or datetime.datetime.fromisoformat

logger = logging.getLogger(__name__)


def cast_to_signature(parameters: dict, callable) -> dict:
    """Cast parameters into the type hints provided by callable's function signature.

    Will resolve functions which have been wrapped using itertools.wrap()
    """
    casted_parameters = parameters.copy()
    for key, hint in get_parameter_hints(callable, names=list(parameters)).items():
        casted_parameters[key] = cast_to_hint(value=casted_parameters[key], hint=hint)

    return casted_parameters


def get_parameter_hints(function: Callable, names: Sequence[str]) -> dict:
    """Get the type hints of the named parameters

    A hint may use a name which cannot be resolved, for example because it is only imported
    for type checkers. That makes no difference to the other parameters.
    """
    while not inspect.isclass(function):
        if isinstance(function, partial):
            function = function.func
        elif inspect.isroutine(function) and isinstance(
            type(function).__call__, WrapperDescriptorType
        ):
            break
        elif hasattr(function, "__wrapped__"):
            # From a decorator which is a class
            function = function.__wrapped__
        else:
            # An object which can be called
            function = type(function).__call__

    try:
        hints = get_type_hints(function)
    except Exception:  # Anything can go wrong, as this evaluates the hints
        hints = _get_resolvable_hints(function, names)
    return {name: hint for name, hint in hints.items() if name in names}


def _get_resolvable_hints(function: Callable, names: Sequence[str]) -> dict:
    if sys.version_info >= (3, 14):
        from annotationlib import Format, get_annotations

        annotations = get_annotations(function, format=Format.FORWARDREF)
    else:
        annotations = function.__annotations__

    hints = {}
    for name, annotation in annotations.items():
        if name not in names:
            continue
        try:
            hints.update(
                get_type_hints(
                    SimpleNamespace(__annotations__={name: annotation}),
                    globalns=getattr(inspect.unwrap(function), "__globals__", {}),
                )
            )
        except Exception as e:
            logger.warning(
                f"Cannot resolve the type hint of parameter '{name}' of {function}. Will "
                f"continue without casting its value. Error was: {e}"
            )
    return hints


V = TypeVar("V")
H = TypeVar("A")

# Create as a list (not tuple) so it can be mutated by
# lightbus user's if it really has to be.
ALLOW_DIRECT_INSTANTIATION = [
    Decimal,
    Enum,
    frozendict,
    UUID,
]


def cast_to_hint(value: V, hint: Type[H]) -> Union[V, H]:
    """Cast a value into a given type hint

    If a value cannot be cast then the original value will be returned
    and a warning emitted
    """
    # pylint: disable=too-many-return-statements
    if value is None:
        return None
    elif hint in (Any, ...):
        return value

    optional_hint = is_optional(hint)
    if optional_hint and value is not None:
        hint = optional_hint

    hint_type, hint_args = parse_hint(hint)
    is_class = inspect.isclass(hint_type)

    if hint_type == Union:
        # We don't attempt to deal with unions for now
        return value
    elif hint == inspect.Parameter.empty:
        # Empty annotation
        return value
    elif isinstance_safe(value, hint):
        # Already correct type
        return value
    elif hasattr(hint, "__from_bus__") and isinstance_safe(value, Mapping):
        # Hint supports custom deserializing. Do the best we can
        # with casting our dict-ish value onto the classes annotation ,
        # then pass the resulting dict to __from_bus__ to deal with as it wishes.
        return _mapping_to_instance(
            mapping=value,
            destination_type=hint,
            instantiator=hint.__from_bus__,
            expand_kwargs=False,
        )
    elif hasattr(hint, "__from_bus__"):
        # Hint supports custom deserializing. This is a non-mapping value,
        # so just pass it do __from_bus__ to do with as it wishes
        return hint.__from_bus__(value)
    elif issubclass_safe(hint, bytes):
        return cast_or_warning(lambda v: b64decode(v.encode("utf8")), value)
    elif type_is_namedtuple(hint) and isinstance_safe(value, Mapping):
        # Namedtuple from dict
        return _mapping_to_instance(mapping=value, destination_type=hint)
    elif type_is_dataclass(hint) and isinstance_safe(value, Mapping):
        # Dataclass from dict
        return _mapping_to_instance(mapping=value, destination_type=hint)
    elif is_class and issubclass_safe(hint_type, datetime.datetime) and isinstance_safe(value, str):
        # Datetime as a string
        return cast_or_warning(iso_datetime_parser, value)
    elif is_class and issubclass_safe(hint_type, datetime.date) and isinstance_safe(value, str):
        # Date as a string
        return cast_or_warning(lambda v: iso_datetime_parser(v).date(), value)
    elif is_class and issubclass_safe(hint_type, list):
        # Lists
        if hint_args and hasattr(value, "__iter__"):
            value = [cast_to_hint(i, hint_args[0]) for i in value]
        return cast_or_warning(list, value)
    elif is_class and issubclass_safe(hint_type, tuple):
        # Tuples
        if hint_args and hasattr(value, "__iter__"):
            if len(hint_args) == 2 and hint_args[1] is ...:
                # Any number of items of one type
                value = [cast_to_hint(i, hint_args[0]) for i in value]
            else:
                hints = chain(hint_args, repeat(Any))
                value = [cast_to_hint(i, hint) for i, hint in zip(value, hints)]
        return cast_or_warning(tuple, value)
    elif is_class and issubclass_safe(hint_type, set):
        # Sets
        if hint_args and hasattr(value, "__iter__"):
            value = [cast_to_hint(i, hint_args[0]) for i in value]
        return cast_or_warning(set, value)
    elif (
        inspect.isclass(hint)
        and hasattr(hint, "__annotations__")
        and not issubclass_safe(hint_type, tuple(ALLOW_DIRECT_INSTANTIATION))
    ):
        logger.warning(
            f"Cannot cast to arbitrary class {hint}, using un-casted value. "
            "If you want to receive custom objects you can 1) "
            "use a NamedTuple, 2) use a dataclass, or 3) specify the "
            "__from_bus__() and __to_bus__() magic methods."
        )
        return value
    elif hint_type is Literal or (hint_args and isinstance_safe(value, hint_type)):
        # For example Dict[str, int] or Sequence[int]. We do not convert the items of these.
        return value
    else:
        return cast_or_warning(hint, value)


T = TypeVar("T")


def _mapping_to_instance(
    mapping: Mapping, destination_type: Type[T], instantiator: Callable = None, expand_kwargs=True
) -> T:
    """Convert a dictionary-like object into an instance of the given type

    This conversion is performed recursively. If the passed type
    class contains child structures, then the corresponding
    child keys of the dictionary will be mapped.

    If `instantiator` is provided, it will be called rather than simply
    calling `destination_type`.

    If `expand_kwargs` is True then the the parameters will be
    expended (i.e. **) when the `destination_type` / `instantiator`
    is called.
    """
    import lightbus.config.structure

    hints = get_type_hints(destination_type, None, lightbus.config.structure.__dict__)
    parameters = {}

    if mapping is None:
        return None

    # Iterate through each key/type-hint pairing in the destination type
    for key, hint in hints.items():
        value = mapping.get(key)

        if key not in mapping:
            # This attribute has not been provided by in the mapping. Skip it
            continue

        field = getattr(destination_type, "__dataclass_fields__", {}).get(key)
        if field and not field.init:
            # The dataclass sets this attribute itself
            continue

        hint_type, hint_args = parse_hint(hint)

        # Is this an Optional[] hint (which looks like Union[Thing, None])
        if is_optional(hint) and value is not None:
            # Yep, it's an Optional. So unwrap it.
            hint = hint_args[0]

        if (
            issubclass_safe(hint_type, Mapping)
            and hint_args
            and len(hint_args) == 2
            and isinstance_safe(value, Mapping)
        ):
            parameters[key] = dict()
            for k, v in value.items():
                parameters[key][k] = cast_to_hint(v, hint_args[1])
        else:
            parameters[key] = cast_to_hint(value, hint)

    instantiator = instantiator or destination_type
    if expand_kwargs:
        return instantiator(**parameters)
    else:
        return instantiator(parameters)


def cast_or_warning(type_, value):
    try:
        return type_(value)
    except Exception as e:
        logger.warning(
            f"Failed to cast value {repr(value)} to type {type_}. Will "
            "continue without casting, but this may cause errors in any "
            f"called code. Error was: {e}"
        )
        return value
