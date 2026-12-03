"""
Tests for `iceaxe.hydration.table_decoder`: building models from rows.

Every decoded instance is compared with `Model(**row)` for the same row, since
the fast path must be indistinguishable from pydantic validation.
"""

import pickle
from copy import copy, deepcopy
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any
from uuid import UUID

import pytest
from pydantic import ConfigDict, ValidationError, field_validator

from iceaxe import Field, TableBase, select
from iceaxe.__tests__.hydration.helpers import (
    OwnerID,
    Priority,
    Row,
    Status,
    assert_identical,
    decode,
    raw_row,
    validated,
)
from iceaxe.base import SharedFieldsSet
from iceaxe.hydration import get_hydration_plan
from iceaxe.session import DBConnection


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


def test_models_outside_the_fast_path_run_pydantic():
    class WithFieldValidator(TableBase, autodetect=False):
        id: int

        @field_validator("id")
        @classmethod
        def double(cls, value: int) -> int:
            return value * 2

    class Stripping(TableBase, autodetect=False):
        model_config = ConfigDict(str_strip_whitespace=True)
        name: str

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


def test_rows_share_fields_set_until_written():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    shared = first.__pydantic_fields_set__
    assert type(shared) is SharedFieldsSet
    assert second.__pydantic_fields_set__ is shared
    assert shared == get_hydration_plan(Row).fields_set

    first.hidden = ["x"]
    assert "hidden" in first.__pydantic_fields_set__
    assert "hidden" not in second.__pydantic_fields_set__
    assert second.__pydantic_fields_set__ is shared


def test_shared_fields_set_rows_copy_and_dump():
    first, second = decode([raw_row(), raw_row(id=2)], Row)
    shared = first.__pydantic_fields_set__

    updated = first.model_copy(update={"hidden": ["y"]})
    assert "hidden" in updated.model_fields_set
    assert "hidden" not in shared

    for copied in (copy(first), deepcopy(first), pickle.loads(pickle.dumps(first))):
        copied.hidden = ["z"]
        assert "hidden" not in shared

    assert "hidden" not in first.model_dump(exclude_unset=True)
    assert second.model_dump(exclude_unset=True) == validated(
        Row, raw_row(id=2)
    ).model_dump(exclude_unset=True)


class RecordStatus(str, Enum):
    ON = "on"
    OFF = "off"


class RecordRow(TableBase, autodetect=False):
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
    status: RecordStatus
    meta: dict[str, int] = Field(is_json=True)
    tags: list[int]


@pytest.mark.asyncio
async def test_asyncpg_records_match_validation(db_connection: DBConnection):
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
    query = select(RecordRow).order_by(RecordRow.id)
    sql, variables = query.build()
    records = await db_connection.conn.fetch(sql, *variables)
    results = await db_connection.exec(query)

    assert get_hydration_plan(RecordRow).fast
    assert len(results) == len(records) == 1000
    for record, result in zip(records, results, strict=True):
        assert_identical(result, validated(RecordRow, dict(record.items())))
    assert type(results[0].whole) is float
    assert type(results[0].owner_id) is OwnerID
