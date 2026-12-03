cdef class FieldDecoder:
    cdef str name
    cdef str column
    cdef Py_ssize_t position
    cdef int kind
    cdef bint nullable
    cdef frozenset types
    cdef object converter
    cdef dict enum_values
    cdef object json_decode
    cdef object field_info
    cdef object uuid_subclass


cdef class TableDecoder:
    cdef object model
    cdef bint fast
    cdef bint extra_allowed
    cdef bint has_defaults
    # Every model field in declaration order, so the fast path builds __dict__
    # in the same order pydantic would.
    cdef list fields
    # Only the fields read from the row.
    cdef list selected
    # Every field name mapped to None, in declaration order.
    cdef dict dict_template
    # One `SharedFieldsSet` for every row this decoder builds.
    cdef object shared_fields_set


cdef TableDecoder build_table_decoder(object model, dict positions)

cdef object decode_table(TableDecoder decoder, object row, bint by_position)

cdef object cast_uuid(object target, object value)
