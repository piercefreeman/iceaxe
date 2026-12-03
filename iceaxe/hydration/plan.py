"""
Precomputed plans for turning database rows into `TableBase` instances.

Building a model through `Model(**row)` runs the full pydantic validator for every
row. For values that come straight from asyncpg, that work is almost always a
no-op: an `int` column is already an `int`, a `timestamptz` is already a
`datetime`, and so on. A hydration plan records, once per model, how to verify
each column cheaply so `table_decoder` can assemble
`__dict__` directly and skip the validator.

The plan only takes that path when the result is guaranteed to be identical to
what pydantic would produce:

- Models that customize construction (a custom `__init__`, validators,
  `model_post_init`, private attributes, or a config that changes how values are
  parsed) always go through pydantic.
- Each value is checked against the exact runtime types pydantic would return
  unchanged. Any value that fails its check sends that row back through
  pydantic, so errors and coercions are the ones pydantic would raise or apply.

"""

from __future__ import annotations

import os
from dataclasses import dataclass, fields as dataclass_fields
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from inspect import isclass
from typing import TYPE_CHECKING, Annotated, Any, Callable, Union, get_args, get_origin
from uuid import UUID
from weakref import WeakKeyDictionary

from pydantic import VERSION as PYDANTIC_VERSION, BaseModel, TypeAdapter
from pydantic_core import PydanticUndefined

from iceaxe.custom_typehints import (
    SimpleSubclassAnnotation,
    get_simple_subclass_converter,
    get_simple_subclass_kind,
)
from iceaxe.field import DBFieldInfo
from iceaxe.logging import LOGGER
from iceaxe.typing import is_union_type, resolve_typehint

if TYPE_CHECKING:
    from iceaxe.base import TableBase

try:
    from asyncpg.pgproto.pgproto import UUID as AsyncpgUUID
except ImportError:  # pragma: no cover - asyncpg always ships pgproto
    AsyncpgUUID = UUID  # type: ignore

# Field kinds, mirrored as integer constants in table_decoder.pyx.
KIND_PASSTHROUGH = 0
"""Any value is accepted unchanged (`Any` annotations)."""
KIND_EXACT = 1
"""The value's type must be one of `types`; it is used unchanged."""
KIND_FLOAT = 2
"""Floats pass unchanged and ints become floats, matching pydantic."""
KIND_ENUM = 3
"""Values are looked up in the enum's value-to-member map."""
KIND_SUBCLASS = 4
"""The value must match `types`, then `converter` rebuilds the declared subclass."""
KIND_JSON = 5
"""`converter` decodes and validates the JSON column."""
KIND_ADAPTER = 6
"""`converter` validates the value with a field-level `TypeAdapter`."""
KIND_DEFAULT = 7
"""The column is not selected; the field's default fills it."""

# Types that asyncpg returns and that pydantic validates as the identical object.
EXACT_TYPES: dict[Any, tuple[type[Any], ...]] = {
    int: (int,),
    str: (str,),
    bool: (bool,),
    bytes: (bytes,),
    UUID: (UUID, AsyncpgUUID),
    datetime: (datetime,),
    date: (date,),
    time: (time,),
    timedelta: (timedelta,),
    Decimal: (Decimal,),
}

#
# Safety gates. The fast path relies on pydantic internals (how instances are laid
# out and which hooks run during validation), so everything here is an allowlist:
# anything not known to be safe sends the model through pydantic, which is slower
# but never different.
#

MAX_VERIFIED_PYDANTIC = (2, 13)
"""
Newest pydantic minor release the fast path has been verified against. Newer
releases fall back to validation until the hydration test suite passes on them
and this is raised; `test_fast_path_is_verified_for_installed_pydantic` fails in
the CI compatibility matrix as soon as a newer release appears.
"""

DISABLE_ENV_VAR = "ICEAXE_DISABLE_FAST_HYDRATION"
"""Set to `1` to build every row through pydantic validation."""

NEUTRAL_CONFIG: dict[str, Any] = {
    "strict": False,
    "str_strip_whitespace": False,
    "str_to_lower": False,
    "str_to_upper": False,
    "str_min_length": 0,
    "str_max_length": None,
    "use_enum_values": False,
    "allow_inf_nan": True,
    "validate_default": False,
    "coerce_numbers_to_str": False,
    "revalidate_instances": "never",
}
"""Config keys that change parsing, allowed only at their default value."""

INERT_CONFIG_KEYS = frozenset(
    {
        # Accepted inputs are unchanged by these: they shape errors,
        # serialization, schema output, or schema building.
        "title",
        "model_title_generator",
        "field_title_generator",
        "use_attribute_docstrings",
        "json_schema_extra",
        "json_schema_mode_override",
        "json_schema_serialization_defaults_required",
        "json_encoders",
        "ser_json_timedelta",
        "ser_json_temporal",
        "ser_json_bytes",
        "ser_json_inf_nan",
        "serialize_by_alias",
        "protected_namespaces",
        "hide_input_in_errors",
        "validation_error_cause",
        "loc_by_alias",
        "arbitrary_types_allowed",
        "defer_build",
        "frozen",
        "validate_assignment",
        "cache_strings",
        "extra",
    }
)
"""Config keys that may take any value without affecting hydration."""

SAFE_DECORATOR_KINDS = frozenset(
    {"field_serializers", "model_serializers", "computed_fields"}
)
"""Decorator categories that only affect output, never validation."""


def _version_is_verified(version: str) -> bool:
    major, minor = (int(part) for part in version.split(".")[:2])
    return (2, 0) <= (major, minor) <= MAX_VERIFIED_PYDANTIC


_fast_hydration_enabled = os.environ.get(DISABLE_ENV_VAR, "") not in {"1", "true"}
_pydantic_verified = _version_is_verified(PYDANTIC_VERSION)
if not _pydantic_verified:
    LOGGER.info(
        f"pydantic {PYDANTIC_VERSION} is newer than the iceaxe hydration fast path "
        f"has been verified against; SELECT rows will be built with full validation"
    )


def set_fast_hydration(enabled: bool) -> None:
    """
    Turn the hydration fast path on or off for this process.

    With it off, every selected row is built through `Model(**row)`. It can also
    be disabled at startup with `ICEAXE_DISABLE_FAST_HYDRATION=1`.
    """
    global _fast_hydration_enabled
    _fast_hydration_enabled = enabled
    _PLAN_CACHE.clear()


def fast_hydration_enabled() -> bool:
    """Whether new hydration plans may use the fast path."""
    return _fast_hydration_enabled and _pydantic_verified


@dataclass(slots=True)
class FieldPlan:
    name: str
    kind: int
    nullable: bool = False
    types: frozenset[type[Any]] = frozenset()
    converter: Callable[[Any], Any] | None = None
    enum_values: dict[Any, Any] | None = None
    field_info: DBFieldInfo | None = None
    uuid_subclass: type[UUID] | None = None
    """
    For KIND_SUBCLASS fields whose target is a plain `UUID` subclass: the decoder
    builds the instance directly instead of calling `converter`.
    """


@dataclass(slots=True)
class HydrationPlan:
    """
    How to build instances of one model from database rows.

    `fast` is False when the model must always be built through pydantic. In that
    case `fields` is still populated with the selected client fields, which the
    row loop uses to assemble keyword arguments.

    """

    model: type[TableBase]
    fast: bool
    fields: list[FieldPlan]
    selected: list[FieldPlan]
    fields_set: frozenset[str]
    extra_allowed: bool


_PLAN_CACHE: WeakKeyDictionary[type[Any], HydrationPlan] = WeakKeyDictionary()


def get_hydration_plan(model: type[TableBase]) -> HydrationPlan:
    plan = _PLAN_CACHE.get(model)
    if plan is None:
        plan = build_hydration_plan(model)
        _PLAN_CACHE[model] = plan
    return plan


def build_hydration_plan(model: type[TableBase]) -> HydrationPlan:
    fields: list[FieldPlan] = []
    fast = fast_hydration_enabled() and _model_allows_fast_path(model)

    for name, info in model.model_fields.items():
        if info.exclude:
            field_plan = FieldPlan(name=name, kind=KIND_DEFAULT, field_info=info)
            if not _default_is_usable(info):
                fast = False
        else:
            classified = _classify_field(name, info)
            if classified is None:
                fast = False
                field_plan = FieldPlan(name=name, kind=KIND_ADAPTER, field_info=info)
            else:
                field_plan = classified
        fields.append(field_plan)

    selected = [field for field in fields if field.kind != KIND_DEFAULT]
    return HydrationPlan(
        model=model,
        fast=fast,
        fields=fields,
        selected=selected,
        fields_set=frozenset(field.name for field in selected),
        extra_allowed=model.model_config.get("extra") == "allow",
    )


def _model_allows_fast_path(model: type[BaseModel]) -> bool:
    if not getattr(model, "__pydantic_complete__", False):
        return False
    if model.__new__ is not object.__new__:
        return False
    if model.__init__ is not BaseModel.__init__:
        return False
    if getattr(model, "__pydantic_post_init__", None) is not None:
        return False
    if getattr(model, "__pydantic_root_model__", False):
        return False

    decorators = model.__pydantic_decorators__
    for category in dataclass_fields(decorators):
        if category.name not in SAFE_DECORATOR_KINDS and getattr(
            decorators, category.name
        ):
            return False

    for key, value in model.model_config.items():
        if key in INERT_CONFIG_KEYS:
            continue
        if key not in NEUTRAL_CONFIG:
            return False
        neutral = NEUTRAL_CONFIG[key]
        if value != neutral and not (neutral is False and value is None):
            return False

    return True


def _default_is_usable(info: DBFieldInfo) -> bool:
    if info.validate_default:
        return False
    if info.default_factory is not None:
        # Factories that read already-validated data need pydantic's validator.
        takes_data = getattr(
            info,
            "default_factory_takes_validated_data",
            getattr(info, "default_factory_takes_data", False),
        )
        return not takes_data
    return info.default is not PydanticUndefined


def _classify_field(name: str, info: DBFieldInfo) -> FieldPlan | None:
    if info.discriminator is not None:
        return None
    # Rows are passed by field name; aliases change which names pydantic accepts.
    if info.alias is not None or info.validation_alias is not None:
        return None

    subclass_metadata = [
        item for item in info.metadata if isinstance(item, SimpleSubclassAnnotation)
    ]
    other_metadata = [
        item for item in info.metadata if not isinstance(item, SimpleSubclassAnnotation)
    ]

    if info.is_json:
        if info.metadata:
            return None
        converter = info.from_db_value
        if (
            type(info).from_db_value is DBFieldInfo.from_db_value
            and info.annotation is not None
        ):
            # Parse and validate in one pass inside pydantic-core rather than
            # json.loads followed by validate_python. Non-string payloads (custom
            # codecs) and any failure go through from_db_value, which raises the
            # same error the validated path would.
            json_adapter = _build_adapter(info)
            if json_adapter is None:
                return None
            validate_json = json_adapter.validate_json
            decode_fallback = info.from_db_value

            def converter(value: Any) -> Any:
                if type(value) is str:
                    return validate_json(value)
                return decode_fallback(value)

        elif type(info).from_db_value is not DBFieldInfo.from_db_value:
            # Custom decoders run before validation, so validate their output too.
            adapter = _build_adapter(info)
            if adapter is None:
                return None
            decode = info.from_db_value
            validate = adapter.validate_python

            def converter(value: Any) -> Any:
                return validate(decode(value))

        return FieldPlan(
            name=name,
            kind=KIND_JSON,
            nullable=_allows_none(info.annotation),
            converter=converter,
        )

    if other_metadata:
        return _adapter_plan(name, info)

    annotation = info.annotation
    nullable = False
    if is_union_type(annotation):
        members = [arg for arg in get_args(annotation) if arg is not type(None)]
        if len(members) != 1 or len(members) == len(get_args(annotation)):
            return _adapter_plan(name, info)
        nullable = True
        annotation = members[0]

    if subclass_metadata:
        return _subclass_plan(name, annotation, subclass_metadata[0], nullable)

    if get_origin(annotation) is Annotated:
        inner, *metadata = get_args(annotation)
        if len(metadata) == 1 and isinstance(metadata[0], SimpleSubclassAnnotation):
            return _subclass_plan(name, inner, metadata[0], nullable)
        return _adapter_plan(name, info)

    if annotation is Any:
        return FieldPlan(name=name, kind=KIND_PASSTHROUGH, nullable=True)

    if annotation in EXACT_TYPES:
        return FieldPlan(
            name=name,
            kind=KIND_EXACT,
            nullable=nullable,
            types=frozenset(EXACT_TYPES[annotation]),
        )

    if annotation is float:
        return FieldPlan(name=name, kind=KIND_FLOAT, nullable=nullable)

    if isclass(annotation) and issubclass(annotation, Enum):
        if getattr(annotation, "__get_pydantic_core_schema__", None) is not None:
            return _adapter_plan(name, info)
        return FieldPlan(
            name=name,
            kind=KIND_ENUM,
            nullable=nullable,
            enum_values=dict(annotation._value2member_map_),
        )

    return _adapter_plan(name, info)


def _subclass_plan(
    name: str,
    annotation: Any,
    metadata: SimpleSubclassAnnotation,
    nullable: bool,
) -> FieldPlan | None:
    kind = get_simple_subclass_kind(annotation)
    if kind is None or metadata.base_type not in EXACT_TYPES:
        return None
    return FieldPlan(
        name=name,
        kind=KIND_SUBCLASS,
        nullable=nullable,
        types=frozenset(EXACT_TYPES[metadata.base_type]),
        converter=metadata._cast_value,
        uuid_subclass=metadata.subtype
        if is_plain_uuid_subclass(metadata.subtype)
        else None,
    )


def is_plain_uuid_subclass(target: Any) -> bool:
    """
    Whether `target(int=value.int)` is exactly "a `target` holding the same int".

    That holds when the subclass keeps UUID's constructor, so the decoder can set
    UUID's `int` and `is_safe` slots itself.
    """
    return (
        isclass(target)
        and issubclass(target, UUID)
        and target is not UUID
        and target.__init__ is UUID.__init__
        and target.__new__ is UUID.__new__
    )


def get_column_uuid_subclass(field: DBFieldInfo) -> type[UUID] | None:
    """The plain UUID subclass a scalar column is declared as, if any."""
    if field.is_json or type(field).from_db_value is not DBFieldInfo.from_db_value:
        return None
    resolved = resolve_typehint(field.annotation)
    if resolved.is_list or not is_plain_uuid_subclass(resolved.runtime_type):
        return None
    uuid_subclass: type[UUID] = resolved.runtime_type
    return uuid_subclass


def get_column_converter(
    field: DBFieldInfo,
) -> tuple[Callable[[Any], Any] | None, bool]:
    """
    How to convert a directly selected column, as `(converter, call_on_none)`.

    JSON columns are decoded, custom `from_db_value` overrides always run (even
    for NULL, since they may map it), and simple subclasses such as
    `CustomUUID(UUID)` are rebuilt as the declared type.
    """
    if field.is_json:
        return field.from_db_value, False
    if type(field).from_db_value is not DBFieldInfo.from_db_value:
        return field.from_db_value, True
    return get_simple_subclass_converter(field.annotation, to_db=False), False


def _adapter_plan(name: str, info: DBFieldInfo) -> FieldPlan | None:
    adapter = _build_adapter(info)
    if adapter is None:
        return None
    return FieldPlan(
        name=name,
        kind=KIND_ADAPTER,
        nullable=_allows_none(info.annotation),
        converter=adapter.validate_python,
    )


def _build_adapter(info: DBFieldInfo) -> TypeAdapter[Any] | None:
    annotation = info.annotation
    if info.metadata:
        annotation = Annotated[annotation, *info.metadata]  # type: ignore
    try:
        return TypeAdapter(annotation)
    except Exception:
        return None


def _allows_none(annotation: Any) -> bool:
    if annotation is Any or annotation is None or annotation is type(None):
        return True
    if is_union_type(annotation) or get_origin(annotation) is Union:
        return any(_allows_none(arg) for arg in get_args(annotation))
    if get_origin(annotation) is Annotated:
        return _allows_none(get_args(annotation)[0])
    return False
