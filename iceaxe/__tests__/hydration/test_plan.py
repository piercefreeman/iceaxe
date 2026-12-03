"""Tests for `iceaxe.hydration.plan`: deciding how each model and field decodes."""

import os
import subprocess
import sys
from typing import Any
from unittest.mock import patch
from uuid import UUID

import pytest
from pydantic import (
    ConfigDict,
    field_serializer,
    field_validator,
    model_validator,
)

from iceaxe import Field, TableBase
from iceaxe.__tests__.hydration.helpers import OwnerID, Row
from iceaxe.field import DBFieldInfo
from iceaxe.hydration import (
    build_hydration_plan,
    fast_hydration_enabled,
    get_hydration_plan,
    set_fast_hydration,
)
from iceaxe.hydration.plan import (
    DISABLE_ENV_VAR,
    KIND_ADAPTER,
    KIND_DEFAULT,
    KIND_ENUM,
    KIND_EXACT,
    KIND_FLOAT,
    KIND_JSON,
    KIND_PASSTHROUGH,
    KIND_SUBCLASS,
    MAX_VERIFIED_PYDANTIC,
    PYDANTIC_VERSION,
    _version_is_verified,
    get_column_converter,
    get_column_uuid_subclass,
    is_plain_uuid_subclass,
)


def test_plan_classifies_fields():
    plan = build_hydration_plan(Row)
    assert plan.fast
    kinds = {field.name: field.kind for field in plan.fields}
    assert kinds == {
        "id": KIND_EXACT,
        "uid": KIND_EXACT,
        "owner_id": KIND_SUBCLASS,
        "maybe_owner": KIND_SUBCLASS,
        "name": KIND_EXACT,
        "body": KIND_EXACT,
        "score": KIND_FLOAT,
        "active": KIND_EXACT,
        "blob": KIND_EXACT,
        "amount": KIND_EXACT,
        "created_at": KIND_EXACT,
        "day": KIND_EXACT,
        "at": KIND_EXACT,
        "span": KIND_EXACT,
        "status": KIND_ENUM,
        "priority": KIND_ENUM,
        "meta": KIND_JSON,
        "tags": KIND_ADAPTER,
        "anything": KIND_PASSTHROUGH,
        "bounded": KIND_ADAPTER,
        "hidden": KIND_DEFAULT,
    }
    assert plan.fields_set == frozenset(kinds) - {"hidden"}
    assert [field.name for field in plan.selected] == list(kinds)[:-1]

    by_name = {field.name: field for field in plan.fields}
    assert by_name["owner_id"].uuid_subclass is OwnerID
    assert not by_name["owner_id"].nullable
    assert by_name["maybe_owner"].nullable


def test_plans_are_cached_per_model():
    assert get_hydration_plan(Row) is get_hydration_plan(Row)
    assert build_hydration_plan(Row) is not get_hydration_plan(Row)


def test_models_that_customize_construction_use_pydantic():
    class WithFieldValidator(TableBase, autodetect=False):
        id: int

        @field_validator("id")
        @classmethod
        def double(cls, value: int) -> int:
            return value * 2

    class WithModelValidator(TableBase, autodetect=False):
        id: int

        @model_validator(mode="after")
        def check(self):
            return self

    class WithInit(TableBase, autodetect=False):
        id: int

        def __init__(self, **data: Any):
            super().__init__(**data)

    class WithPostInit(TableBase, autodetect=False):
        id: int

        def model_post_init(self, context: Any) -> None:
            pass

    class Stripping(TableBase, autodetect=False):
        model_config = ConfigDict(str_strip_whitespace=True)
        name: str

    class Strict(TableBase, autodetect=False):
        model_config = ConfigDict(strict=True)
        id: int

    class Required(TableBase, autodetect=False):
        id: int
        secret: str = Field(exclude=True)

    for model in (
        WithFieldValidator,
        WithModelValidator,
        WithInit,
        WithPostInit,
        Stripping,
        Strict,
        Required,
    ):
        assert not get_hydration_plan(model).fast, model


def test_serializers_keep_the_fast_path():
    class WithSerializer(TableBase, autodetect=False):
        id: int

        @field_serializer("id")
        def serialize(self, value: int) -> str:
            return str(value)

    assert get_hydration_plan(WithSerializer).fast


def test_extra_allow_is_recorded():
    class Extra(TableBase, autodetect=False):
        model_config = ConfigDict(extra="allow")
        id: int

    assert get_hydration_plan(Extra).extra_allowed
    assert not get_hydration_plan(Row).extra_allowed


def test_is_plain_uuid_subclass():
    class CustomNew(UUID):
        def __new__(cls, *args: Any, **kwargs: Any):
            return super().__new__(cls)

    class CustomInit(UUID):
        def __init__(self, value: str):
            super().__init__(value)

    assert is_plain_uuid_subclass(OwnerID)
    for target in (UUID, CustomNew, CustomInit, str, None):
        assert not is_plain_uuid_subclass(target), target


def test_column_conversions():
    class CustomField(DBFieldInfo):
        def from_db_value(self, value):
            return f"custom:{value}"

    class Columns(TableBase, autodetect=False):
        owner: OwnerID
        maybe_owner: OwnerID | None
        owners: list[OwnerID]
        payload: dict[str, int] = Field(is_json=True)
        plain: int

    fields = Columns.model_fields
    assert get_column_uuid_subclass(fields["owner"]) is OwnerID
    assert get_column_uuid_subclass(fields["maybe_owner"]) is OwnerID
    assert get_column_uuid_subclass(fields["owners"]) is None
    assert get_column_uuid_subclass(fields["plain"]) is None

    converter, call_on_none = get_column_converter(fields["payload"])
    assert converter is not None and not call_on_none
    assert converter('{"a": "1"}') == {"a": 1}

    converter, call_on_none = get_column_converter(fields["owners"])
    assert converter is not None and not call_on_none
    [owner] = converter([UUID(int=1)])
    assert type(owner) is OwnerID

    assert get_column_converter(fields["plain"]) == (None, False)

    custom = CustomField()
    converter, call_on_none = get_column_converter(custom)
    assert call_on_none
    assert converter is not None and converter(None) == "custom:None"


@pytest.mark.parametrize(
    "annotation",
    [list[str], tuple[int, int], int | str, dict[str, Any]],
)
def test_other_annotations_validate_through_an_adapter(annotation: Any):
    class Other(TableBase, autodetect=False):
        value: annotation  # type: ignore[valid-type]

    [field] = get_hydration_plan(Other).fields
    assert field.kind == KIND_ADAPTER
    assert field.converter is not None


def test_fast_path_is_verified_for_installed_pydantic():
    # Fails in the CI compatibility matrix when a newer pydantic is released.
    # Raise MAX_VERIFIED_PYDANTIC once the hydration tests pass on it.
    assert _version_is_verified(PYDANTIC_VERSION), (
        f"pydantic {PYDANTIC_VERSION} is newer than MAX_VERIFIED_PYDANTIC "
        f"{MAX_VERIFIED_PYDANTIC}; the fast path is off until it is verified"
    )
    assert fast_hydration_enabled()


def test_version_gate():
    newest = ".".join(str(part) for part in MAX_VERIFIED_PYDANTIC)
    assert _version_is_verified("2.0.0")
    assert _version_is_verified(f"{newest}.9")
    assert not _version_is_verified(
        f"{MAX_VERIFIED_PYDANTIC[0]}.{MAX_VERIFIED_PYDANTIC[1] + 1}.0"
    )
    assert not _version_is_verified("3.0.0")
    assert not _version_is_verified("1.10.0")


def test_set_fast_hydration_rebuilds_plans():
    assert get_hydration_plan(Row).fast
    set_fast_hydration(False)
    try:
        assert not fast_hydration_enabled()
        assert not get_hydration_plan(Row).fast
    finally:
        set_fast_hydration(True)
    assert get_hydration_plan(Row).fast


def test_disable_env_var_turns_the_fast_path_off():
    script = (
        "from iceaxe.hydration import fast_hydration_enabled;"
        "print(fast_hydration_enabled())"
    )
    environment = {**os.environ, DISABLE_ENV_VAR: "1"}
    result = subprocess.run(
        [sys.executable, "-c", script],
        env=environment,
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "False"


def test_unknown_config_keys_use_pydantic():
    class Inert(TableBase, autodetect=False):
        model_config = ConfigDict(title="Inert", frozen=True, extra="forbid")
        id: int

    class Unknown(TableBase, autodetect=False):
        model_config = ConfigDict(regex_engine="python-re")
        id: int

    assert get_hydration_plan(Inert).fast
    assert not get_hydration_plan(Unknown).fast


def test_decorator_kinds_outside_the_allowlist_use_pydantic():
    class WithSerializer(TableBase, autodetect=False):
        id: int

        @field_serializer("id")
        def serialize(self, value: int) -> str:
            return str(value)

    # Any decorator category not explicitly allowed (such as one added by a
    # future pydantic release) disables the fast path.
    assert build_hydration_plan(WithSerializer).fast
    with patch(
        "iceaxe.hydration.plan.SAFE_DECORATOR_KINDS",
        frozenset({"model_serializers", "computed_fields"}),
    ):
        assert not build_hydration_plan(WithSerializer).fast


def test_fields_with_aliases_or_validated_defaults_use_pydantic():
    class Aliased(TableBase, autodetect=False):
        id: int = Field(alias="identifier")

    class ValidatedDefault(TableBase, autodetect=False):
        id: int
        hidden: str = Field(default="x", exclude=True, validate_default=True)

    assert not get_hydration_plan(Aliased).fast
    assert not get_hydration_plan(ValidatedDefault).fast
