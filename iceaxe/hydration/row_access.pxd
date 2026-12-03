# Shared helpers for reading SELECT columns out of a result row.
#
# asyncpg Records are read by position, which skips the per-cell name lookup.
# Any other mapping (tests pass plain dicts) is read by column name.


cdef inline object read_column(
    object row, bint by_position, Py_ssize_t position, str column
):
    if by_position:
        return row[position]
    try:
        return row[column]
    except KeyError:
        raise KeyError(f"Key '{column}' not found in value.")


cdef inline Py_ssize_t column_position(dict positions, str column) except -2:
    """Resolve a column's index, or -1 when rows are read by name."""
    if positions is None:
        return -1
    try:
        return positions[column]
    except KeyError:
        raise KeyError(f"Key '{column}' not found in value.")
