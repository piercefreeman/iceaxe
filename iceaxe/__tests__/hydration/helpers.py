"""
Shared models and assertions for hydration tests.

The fast path must be indistinguishable from `Model(**row)`, so tests build the
same rows both ways and compare the instances with `assert_identical`.
"""

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum, IntEnum
from typing import Any
from uuid import UUID

from pydantic import Field as PydanticField

from iceaxe import Field, TableBase, select
from iceaxe.session_optimized import optimize_exec_casting
from iceaxe.typing import is_base_table, is_column, is_function_metadata


class Status(str, Enum):
    ACTIVE = "active"
    ARCHIVED = "archived"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


class OwnerID(UUID):
    pass


class Row(TableBase, autodetect=False):
    """One field of every kind the hydration plan distinguishes."""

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
    """What the decoder produced before the fast path: `Model(**row)`."""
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
    """A `Row` result keyed the way SELECT aliases its columns."""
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
