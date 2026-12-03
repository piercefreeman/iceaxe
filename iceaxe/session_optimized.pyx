"""
Entry point for converting SELECT result rows into Python values.

Table selections are delegated to `iceaxe.hydration.table_decoder`. This module
handles dispatch across the selected items, direct column/alias/function values
(including each column's `from_db_value` or subclass conversion), and pausing the
garbage collector while large result sets are built.

"""

import gc
from typing import Any, List, Tuple

from asyncpg import Record

from iceaxe.alias_values import Alias
from iceaxe.hydration.plan import get_column_converter, get_column_uuid_subclass
from iceaxe.hydration.row_access cimport column_position, read_column
from iceaxe.hydration.table_decoder cimport (
    TableDecoder,
    build_table_decoder,
    cast_uuid,
    decode_table,
)

# Below this many rows the GC pause costs more than the collections it avoids.
GC_PAUSE_MIN_ROWS = 512


cdef class _ValueSelect:
    """A non-table selection: one column read straight from the row."""

    cdef str column
    cdef Py_ssize_t position
    cdef object converter
    cdef bint convert_none
    cdef object uuid_subclass


cdef str _value_column(object select_raw, tuple select_type):
    raw_is_table, raw_is_column, raw_is_function_metadata = select_type
    if raw_is_column:
        return f"{select_raw.root_model.get_table_name()}_{select_raw.key}"
    if raw_is_function_metadata:
        return select_raw.local_name
    if isinstance(select_raw, Alias):
        return select_raw.name
    raise TypeError(f"Unsupported select value: {select_raw!r}")


def optimize_exec_casting(
    values: List[Any],
    select_raws: List[Any],
    select_types: List[Tuple[bool, bool, bool]],
) -> List[Any]:
    cdef Py_ssize_t num_selects = len(select_raws)
    cdef Py_ssize_t num_values = len(values)
    cdef bint gc_paused = False

    if len(select_types) != num_selects:
        raise ValueError("Select values and types must have the same length.")
    if num_values == 0:
        # Still reject unsupported selections, even when nothing came back.
        for select_raw, select_type in zip(select_raws, select_types):
            if not select_type[0]:
                _value_column(select_raw, tuple(select_type))
        return []

    # Allocating thousands of tracked objects triggers repeated collections that
    # rescan everything allocated so far. Nothing in this loop yields to the event
    # loop, so pausing collection here only defers the work to a single pass.
    if num_values >= GC_PAUSE_MIN_ROWS and gc.isenabled():
        gc.disable()
        gc_paused = True
    try:
        return _decode_rows(values, select_raws, select_types, num_selects, num_values)
    finally:
        if gc_paused:
            gc.enable()


cdef list _decode_rows(
    list values,
    list select_raws,
    list select_types,
    Py_ssize_t num_selects,
    Py_ssize_t num_values,
):
    cdef Py_ssize_t i, j
    cdef list result_all = [None] * num_values
    cdef list decoders = [None] * num_selects
    cdef object first = values[0]
    cdef bint by_position = isinstance(first, Record)
    cdef dict positions = None
    cdef object select_raw, row, item
    cdef _ValueSelect value_select
    cdef list row_items

    if by_position:
        positions = {}
        for i, column in enumerate(first.keys()):
            positions.setdefault(column, i)

    for j in range(num_selects):
        select_raw = select_raws[j]
        select_type = tuple(select_types[j])
        if select_type[0]:
            decoders[j] = build_table_decoder(select_raw, positions)
        else:
            value_select = _ValueSelect()
            value_select.column = _value_column(select_raw, select_type)
            value_select.position = column_position(positions, value_select.column)
            value_select.converter = None
            value_select.convert_none = False
            value_select.uuid_subclass = None
            if select_type[1]:
                field_definition = select_raw.field_definition
                value_select.uuid_subclass = get_column_uuid_subclass(field_definition)
                if value_select.uuid_subclass is None:
                    converter, convert_none = get_column_converter(field_definition)
                    value_select.converter = converter
                    value_select.convert_none = convert_none
            decoders[j] = value_select

    if num_selects == 1:
        decoder = decoders[0]
        if isinstance(decoder, TableDecoder):
            for i in range(num_values):
                result_all[i] = decode_table(
                    <TableDecoder>decoder, values[i], by_position
                )
        else:
            for i in range(num_values):
                result_all[i] = _read_value(
                    <_ValueSelect>decoder, values[i], by_position
                )
        return result_all

    for i in range(num_values):
        row = values[i]
        row_items = [None] * num_selects
        for j in range(num_selects):
            decoder = decoders[j]
            if isinstance(decoder, TableDecoder):
                item = decode_table(<TableDecoder>decoder, row, by_position)
            else:
                item = _read_value(<_ValueSelect>decoder, row, by_position)
            row_items[j] = item
        result_all[i] = tuple(row_items)

    return result_all


cdef inline object _read_value(_ValueSelect select, object row, bint by_position):
    cdef object item = read_column(row, by_position, select.position, select.column)
    if item is None:
        if select.convert_none:
            return select.converter(item)
        return None
    if select.uuid_subclass is not None:
        return cast_uuid(select.uuid_subclass, item)
    if select.converter is not None:
        return select.converter(item)
    return item
