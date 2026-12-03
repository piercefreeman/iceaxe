"""
Tests for `iceaxe.hydration.row_access`: reading SELECT columns from a row.

The helpers are inline Cython, so they are exercised through
`optimize_exec_casting`. asyncpg Records are read by position and any other
mapping by column name; both must find the same values and report a missing
column the same way.
"""

from typing import Any

import pytest

from iceaxe import TableBase
from iceaxe.__tests__.hydration.helpers import decode
from iceaxe.session import DBConnection


class Pair(TableBase, autodetect=False):
    a: int
    b: str


@pytest.mark.asyncio
async def test_records_are_read_by_column_name_not_select_order(
    db_connection: DBConnection,
):
    # Columns come back in a different order than the model declares them.
    records = await db_connection.conn.fetch(
        "SELECT 'x' AS pair_b, 1 AS pair_a UNION ALL SELECT 'y', 2"
    )
    results = decode(list(records), Pair)
    assert [(row.a, row.b) for row in results] == [(1, "x"), (2, "y")]
    assert decode(list(records), (Pair.b, Pair.a)) == [("x", 1), ("y", 2)]


@pytest.mark.asyncio
async def test_records_and_mappings_decode_identically(db_connection: DBConnection):
    records = await db_connection.conn.fetch("SELECT 1 AS pair_a, 'x' AS pair_b")
    mappings: list[Any] = [dict(record.items()) for record in records]
    for selection in (Pair, Pair.a, (Pair, Pair.b)):
        assert decode(list(records), selection) == decode(mappings, selection)


@pytest.mark.asyncio
async def test_missing_columns_report_the_column_name(db_connection: DBConnection):
    records = await db_connection.conn.fetch("SELECT 1 AS pair_a")
    mappings: list[Any] = [{"pair_a": 1}]
    for rows in (list(records), mappings):
        for selection in (Pair, Pair.b):
            with pytest.raises(KeyError, match="Key 'pair_b' not found"):
                decode(rows, selection)
