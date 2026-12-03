"""
The hydration fast path must be indistinguishable from `Model(**row)`.

Each test builds the same rows through `optimize_exec_casting` and through
pydantic directly, then compares the instances in full: field values and their
exact types, `__dict__` order, `__pydantic_fields_set__`, extras, and repr.
"""

import gc
import pickle
from copy import copy, deepcopy
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Any
from uuid import UUID

import pytest
from pydantic import (
    ConfigDict,
    Field as PydanticField,
    ValidationError,
    field_serializer,
    field_validator,
    model_validator,
)

from iceaxe import Field, TableBase, select
from iceaxe.base import SharedFieldsSet
from iceaxe.hydration import build_hydration_plan, get_hydration_plan
from iceaxe.hydration.plan import (
    KIND_ADAPTER,
    KIND_DEFAULT,
    KIND_ENUM,
    KIND_EXACT,
    KIND_FLOAT,
    KIND_JSON,
    KIND_PASSTHROUGH,
    KIND_SUBCLASS,
)
from iceaxe.session import DBConnection
from iceaxe.session_optimized import GC_PAUSE_MIN_ROWS, optimize_exec_casting
from iceaxe.typing import is_base_table, is_column, is_function_metadata


@pytest.fixture
def clear_table():
    # Most tests here decode rows directly without touching the database.
    pass


class Status(str, Enum):
    ACTIVE = "active"
    ARCHIVED = "archived"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


class OwnerID(UUID):
    pass


class Row(TableBase, autodetect=False):
    id: int = Field(primary_key=True)
    uid: UUID
    owner_id: OwnerID
    maybe_owner: OwnerID | None
    name: str
    body: str | None
    score: float
    active: bool
    blob: bytes
    amount: Decimal
    created_at: datetime
    day: date
    at: time
    span: timedelta
    status: Status
    priority: Priority | None
    meta: dict[str, int] = Field(is_json=True)
    tags: list[int]
    anything: Any
    bounded: int = PydanticField(ge=0)
    hidden: list[str] = Field(default_factory=list, exclude=True)


def decode(values: list[Any], selection: Any) -> list[Any]:
    query = select(selection)
    types = [
        (is_base_table(raw), is_column(raw), is_function_metadata(raw))
        for raw in query._select_raw
    ]
    return optimize_exec_casting(values, query._select_raw, types)


def validated(model: type[TableBase], raw: dict[str, Any]) -> TableBase:
    """What the pre-fast-path decoder produced: `Model(**row)`."""
    prefix = f"{model.get_table_name()}_"
    kwargs = {}
    for key, value in raw.items():
        name = key.removeprefix(prefix)
        info = model.model_fields[name]
        if value is not None and info.is_json:
            value = info.from_db_value(value)
        kwargs[name] = value
    return model(**kwargs)


def assert_identical(actual: Any, expected: Any):
    assert type(actual) is type(expected)
    assert list(actual.__dict__) == list(expected.__dict__)
    for name, value in expected.__dict__.items():
        assert actual.__dict__[name] == value, name
        assert type(actual.__dict__[name]) is type(value), name
    assert set(actual.__pydantic_fields_set__) == expected.__pydantic_fields_set__
    assert actual.__pydantic_extra__ == expected.__pydantic_extra__
    assert actual.__pydantic_private__ == expected.__pydantic_private__
    assert repr(actual) == repr(expected)
    assert actual.model_dump() == expected.model_dump()
    assert actual.model_dump_json() == expected.model_dump_json()
    assert actual.get_modified_attributes() == {}


def raw_row(**overrides: Any) -> dict[str, Any]:
    values = {
        "id": 1,
        "uid": UUID(int=1),
        "owner_id": UUID(int=2),
        "maybe_owner": None,
        "name": "Row 1",
        "body": None,
        "score": 0.5,
        "active": True,
        "blob": b"\x00\x01",
        "amount": Decimal("1.50"),
        "created_at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        "day": date(2026, 1, 2),
        "at": time(12, 30),
        "span": timedelta(hours=1),
        "status": "active",
        "priority": 2,
        "meta": '{"a": 1, "b": 2}',
        "tags": [1, 2, 3],
        "anything": {"nested": [1]},
        "bounded": 3,
    }
    values.update(overrides)
    return {f"row_{key}": value for key, value in values.items()}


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
    assert get_hydration_plan(Row) is get_hydration_plan(Row)


def test_fast_path_matches_validation():
    rows = [
        raw_row(),
        raw_row(id=2, maybe_owner=UUID(int=3), body="text", priority=None),
    ]
    results = decode(rows, Row)
    for raw, result in zip(rows, results, strict=True):
        assert_identical(result, validated(Row, raw))
    assert type(results[1].owner_id) is OwnerID
    assert type(results[1].maybe_owner) is OwnerID
    assert results[0].status is Status.ACTIVE
    assert results[0].priority is Priority.HIGH


def test_defaults_are_fresh_per_row():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    assert first.hidden == [] and first.hidden is not second.hidden
    assert "hidden" not in first.__pydantic_fields_set__


@pytest.mark.parametrize(
    "overrides",
    [
        # Values pydantic coerces: the row falls back and gets the coercion.
        {"score": 3},
        {"id": "7"},
        {"active": 1},
        {"uid": "00000000-0000-0000-0000-000000000001"},
        {"owner_id": "00000000-0000-0000-0000-000000000002"},
        {"status": Status.ARCHIVED},
        {"priority": "1"},
        {"created_at": "2026-01-02T03:04:05Z"},
        {"tags": ("4", 5)},
        {"meta": {"a": "3"}},
    ],
)
def test_mismatched_values_fall_back_to_validation(overrides: dict[str, Any]):
    raw = raw_row(**overrides)
    [result] = decode([raw], Row)
    assert_identical(result, validated(Row, raw))


@pytest.mark.parametrize(
    "overrides",
    [
        {"id": None},
        {"id": "not a number"},
        {"status": "unknown"},
        {"priority": 7},
        {"bounded": -1},
        {"meta": '{"a": "x"}'},
        {"meta": "not json"},
        {"tags": None},
        {"owner_id": None},
    ],
)
def test_invalid_values_raise_the_validation_error(overrides: dict[str, Any]):
    raw = raw_row(**overrides)
    with pytest.raises((ValidationError, ValueError)) as expected:
        validated(Row, raw)
    with pytest.raises(type(expected.value)) as actual:
        decode([raw], Row)
    assert str(actual.value) == str(expected.value)


def test_all_null_row_is_an_unmatched_outer_join():
    raw = {key: None for key in raw_row()}
    assert decode([raw], Row) == [None]
    assert decode([raw, raw_row()], (Row, Row.id))[0] == (None, None)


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

    class WithSerializer(TableBase, autodetect=False):
        id: int

        @field_serializer("id")
        def serialize(self, value: int) -> str:
            return str(value)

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

    # Serializers only affect output, so they keep the fast path.
    assert get_hydration_plan(WithSerializer).fast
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

    [doubled] = decode([{"withfieldvalidator_id": 2}], WithFieldValidator)
    assert doubled.id == 4

    [stripped] = decode([{"stripping_name": "  padded  "}], Stripping)
    assert stripped.name == "padded"


def test_extra_allow_models_get_an_empty_extra_dict():
    class Extra(TableBase, autodetect=False):
        model_config = ConfigDict(extra="allow")
        id: int

    [result] = decode([{"extra_id": 1}], Extra)
    assert_identical(result, Extra(id=1))
    assert result.__pydantic_extra__ == {}


def test_hydrated_models_track_writes_and_copy():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    first.name = "changed"
    assert first.get_modified_attributes() == {"name": "changed"}
    assert second.get_modified_attributes() == {}
    assert "name" in first.__pydantic_fields_set__
    assert first.model_copy(update={"id": 9}).id == 9


def test_gc_is_restored_after_decoding():
    rows = [raw_row(id=index) for index in range(GC_PAUSE_MIN_ROWS)]
    assert gc.isenabled()
    decode(rows, Row)
    assert gc.isenabled()

    rows[-1] = raw_row(id=None)
    with pytest.raises(ValidationError):
        decode(rows, Row)
    assert gc.isenabled()

    gc.disable()
    try:
        decode(rows[:-1], Row)
        assert not gc.isenabled()
    finally:
        gc.enable()


@pytest.mark.asyncio
async def test_asyncpg_records_match_validation(db_connection: DBConnection):
    class Status2(str, Enum):
        ON = "on"
        OFF = "off"

    class Record(TableBase, autodetect=False):
        table_name = "hydration_records"

        id: int = Field(primary_key=True)
        uid: UUID
        owner_id: OwnerID
        parent_id: OwnerID | None
        name: str
        score: float
        whole: float
        amount: Decimal
        created_at: datetime
        status: Status2
        meta: dict[str, int] = Field(is_json=True)
        tags: list[int]

    await db_connection.conn.execute(
        """
        CREATE TEMP TABLE hydration_records AS
        SELECT i AS id,
               md5(i::text)::uuid AS uid,
               md5((i + 1)::text)::uuid AS owner_id,
               CASE WHEN i % 2 = 0 THEN NULL ELSE md5(i::text)::uuid END AS parent_id,
               'Row ' || i AS name,
               i::double precision / 3 AS score,
               i AS whole,
               (i / 7.0)::numeric(10, 4) AS amount,
               now() - (i || ' seconds')::interval AS created_at,
               CASE WHEN i % 2 = 0 THEN 'on' ELSE 'off' END AS status,
               json_build_object('a', i)::jsonb AS meta,
               ARRAY[i, i + 1] AS tags
        FROM generate_series(1, 1000) AS i
        """
    )
    query = select(Record).order_by(Record.id)
    sql, variables = query.build()
    records = await db_connection.conn.fetch(sql, *variables)
    results = await db_connection.exec(query)

    assert get_hydration_plan(Record).fast
    assert len(results) == len(records) == 1000
    for record, result in zip(records, results, strict=True):
        assert_identical(result, validated(Record, dict(record.items())))
    assert type(results[0].whole) is float
    assert type(results[0].owner_id) is OwnerID


def test_rows_share_fields_set_until_written():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    shared = first.__pydantic_fields_set__
    assert type(shared) is SharedFieldsSet
    assert second.__pydantic_fields_set__ is shared
    assert shared == get_hydration_plan(Row).fields_set

    # Writing a field that was not set gives this row its own set.
    first.hidden = ["x"]
    assert type(first.__pydantic_fields_set__) is set
    assert "hidden" in first.__pydantic_fields_set__
    assert "hidden" not in second.__pydantic_fields_set__
    assert second.__pydantic_fields_set__ is shared

    # Handing the set out also unshares it, so callers can mutate it safely.
    fields_set = second.model_fields_set
    assert type(fields_set) is set
    fields_set.add("hidden")
    assert "hidden" not in shared

    with pytest.raises(TypeError, match="shared"):
        shared.add("hidden")
    with pytest.raises(TypeError, match="shared"):
        shared |= {"hidden"}


def test_shared_fields_set_survives_copies_and_dumps():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    shared = first.__pydantic_fields_set__

    updated = first.model_copy(update={"hidden": ["y"]})
    assert "hidden" in updated.model_fields_set
    assert "hidden" not in shared

    for copied in (copy(first), deepcopy(first), pickle.loads(pickle.dumps(first))):
        assert type(copied.__pydantic_fields_set__) is set
        assert copied.__pydantic_fields_set__ == shared
        copied.hidden = ["z"]
        assert "hidden" not in shared

    assert "hidden" not in first.model_dump(exclude_unset=True)
    assert second.model_dump(exclude_unset=True) == validated(
        Row, raw_row(id=2)
    ).model_dump(exclude_unset=True)
