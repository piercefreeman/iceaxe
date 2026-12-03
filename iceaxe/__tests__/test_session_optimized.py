import gc
import weakref
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID

import pytest
from pydantic import ValidationError, field_validator, model_validator

from iceaxe import Field, TableBase, alias, func, select
from iceaxe.__tests__.hydration.helpers import Row as HydrationRow, raw_row
from iceaxe.custom_typehints import get_simple_subclass_kind
from iceaxe.field import DBFieldInfo
from iceaxe.session_optimized import GC_PAUSE_MIN_ROWS, optimize_exec_casting
from iceaxe.typing import column, is_base_table, is_column, is_function_metadata


@pytest.fixture
def clear_table():
    # Exercise the decoder directly without the autouse database fixture.
    pass


def decode(values, selections):
    query = select(selections)
    types = [
        (is_base_table(raw), is_column(raw), is_function_metadata(raw))
        for raw in query._select_raw
    ]
    return optimize_exec_casting(values, query._select_raw, types)


def test_model_decoding_preserves_validation_and_initialization():
    calls = []

    class Row(TableBase, autodetect=False):
        id: int
        payload: dict[str, int] = Field(is_json=True)
        hidden: str = Field(default="default", exclude=True)

        def __init__(self, **data):
            calls.append("init")
            super().__init__(**data)

        @field_validator("id")
        @classmethod
        def positive_id(cls, value):
            calls.append("field")
            if value < 0:
                raise ValueError("negative ID")
            return value

        @model_validator(mode="after")
        def record_validation(self):
            calls.append("model")
            return self

        def model_post_init(self, context):
            calls.append("post_init")

    raw = {"row_id": "1", "row_payload": '{"count": "2"}'}
    results = decode([raw, raw], Row)
    for result in results:
        assert result.id == 1
        assert result.payload == {"count": 2}
        assert result.hidden == "default"
        assert result.get_modified_attributes() == {}
    assert calls == ["init", "field", "post_init", "model"] * 2
    results[0].id = 3
    assert results[0].get_modified_attributes() == {"id": 3}
    assert results[1].get_modified_attributes() == {}
    assert (
        results[0].modified_attrs_callbacks is not results[1].modified_attrs_callbacks
    )
    with pytest.raises(ValidationError, match="negative ID"):
        decode([{**raw, "row_id": -1}], Row)
    with pytest.raises(ValidationError):
        decode([{**raw, "row_payload": '{"count": "invalid"}'}], Row)


def test_mixed_selections_and_null_outer_join():
    class Row(TableBase, autodetect=False):
        id: int
        payload: dict[str, int] | None = Field(is_json=True)

    count = func.count(Row.id)
    query = select((Row, Row.payload, count, alias("label", str)))
    count_raw = query._select_raw[2]
    assert is_function_metadata(count_raw)
    count_name = count_raw.local_name
    raw = {
        "row_id": 0,
        "row_payload": '{"count": 0}',
        count_name: 2,
        "label": "first",
    }
    empty = {"row_id": None, "row_payload": None, count_name: 0, "label": None}
    results = optimize_exec_casting(
        [raw, empty],
        query._select_raw,
        [
            (True, False, False),
            (False, True, False),
            (False, False, True),
            (False, False, False),
        ],
    )
    assert results[0][0].id == 0
    assert results[0][0].payload == {"count": 0}
    assert results[0][1:] == ({"count": 0}, 2, "first")
    assert results[1] == (None, None, 0, None)
    assert decode([], Row) == []
    assert decode([empty], Row) == [None]


def test_unicode_names_and_missing_columns():
    class Row(TableBase, autodetect=False):
        table_name = "\u00e9v\u00e9nement"
        clé: int

    assert decode([{"événement_clé": 1}], Row)[0].clé == 1
    assert decode([{"événement_clé": 1}], Row.clé) == [1]
    for selection in (Row, Row.clé):
        with pytest.raises(KeyError, match="Key 'événement_clé' not found"):
            decode([{}], selection)


def test_error_releases_already_constructed_models():
    references = []

    class Row(TableBase, autodetect=False):
        id: int

        def model_post_init(self, context):
            references.append(weakref.ref(self))

    def fail():
        with pytest.raises(KeyError, match="missing"):
            decode([{"row_id": 1}], (Row, alias("missing", int)))

    for _ in range(10):
        fail()
    gc.collect()
    assert len(references) == 10
    assert all(reference() is None for reference in references)


def test_column_casts_are_precomputed_and_preserve_other_results():
    class CustomUUID(UUID):
        pass

    class Row(TableBase, autodetect=False):
        id: CustomUUID
        ids: list[CustomUUID] | None
        count: int

    raw = UUID(int=1)
    selections = (Row.count, Row.id, Row.ids)
    rows = [
        {"row_count": 3, "row_id": raw, "row_ids": [raw]},
        {"row_count": 4, "row_id": None, "row_ids": None},
    ] * 100
    with patch(
        "iceaxe.custom_typehints.get_simple_subclass_kind",
        wraps=get_simple_subclass_kind,
    ) as classify:
        results = decode(rows, selections)
    # Conversions are resolved once per column, not once per row.
    assert classify.call_count < 10
    assert results[0] == (3, raw, [raw])
    assert type(results[0][1]) is CustomUUID
    assert type(results[0][2][0]) is CustomUUID
    assert results[1] == (4, None, None)
    assert decode([{"row_count": 1}, {"row_count": 2}], Row.count) == [1, 2]
    assert (
        type(decode([{"row_id": "00000000-0000-0000-0000-000000000001"}], Row.id)[0])
        is CustomUUID
    )


def test_column_casts_preserve_custom_field_deserializers():
    class CustomField(DBFieldInfo):
        def from_db_value(self, value):
            return f"custom:{value}"

    class Row(TableBase, autodetect=False):
        id: int

    selected = column(Row.id)
    selected.field_definition = CustomField()
    query = select(cast(Any, selected))
    assert optimize_exec_casting(
        [{"row_id": 1}, {"row_id": None}],
        query._select_raw,
        [(False, True, False)],
    ) == ["custom:1", "custom:None"]


def test_invalid_select_metadata():
    with pytest.raises(ValueError, match="same length"):
        optimize_exec_casting([], [int], [])
    with pytest.raises(TypeError, match="Unsupported select"):
        optimize_exec_casting([], [cast(Any, int)], [(False, False, False)])


def test_gc_is_paused_for_large_results_and_restored():
    rows = [raw_row(id=index) for index in range(GC_PAUSE_MIN_ROWS)]
    seen_enabled: list[bool] = []
    original_init = HydrationRow.__init__

    assert gc.isenabled()
    decode(rows, HydrationRow)
    assert gc.isenabled()

    # A failing row still re-enables the collector.
    rows[-1] = raw_row(id=None)
    with pytest.raises(ValidationError):
        decode(rows, HydrationRow)
    assert gc.isenabled()

    # Fallback rows run while collection is paused.
    def spy(self, **data):
        seen_enabled.append(gc.isenabled())
        original_init(self, **data)

    with patch.object(HydrationRow, "__init__", spy):
        decode([raw_row(id="1")] * GC_PAUSE_MIN_ROWS, HydrationRow)
    assert seen_enabled and not any(seen_enabled)
    assert gc.isenabled()

    # Small results and a collector that was already off are left alone.
    seen_enabled.clear()
    with patch.object(HydrationRow, "__init__", spy):
        decode([raw_row(id="1")], HydrationRow)
    assert seen_enabled == [True]

    gc.disable()
    try:
        decode(rows[:-1], HydrationRow)
        assert not gc.isenabled()
    finally:
        gc.enable()
