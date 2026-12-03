"""
Per-row construction of `TableBase` instances from a hydration plan.

`decode_table` takes the fast path when the model's plan allows it: each value is
checked against the exact type pydantic would accept unchanged, and the instance
is assembled directly from `__dict__`. Any value that fails its check, and every
model whose plan is not fast, goes through `Model(**row)` instead.

"""

from cpython.dict cimport PyDict_Copy
from cpython.object cimport PyObject_GenericSetAttr

from uuid import UUID, SafeUUID

from iceaxe.base import SharedFieldsSet
from iceaxe.hydration.plan import (
    KIND_ADAPTER,
    KIND_DEFAULT,
    KIND_ENUM,
    KIND_EXACT,
    KIND_FLOAT,
    KIND_JSON,
    KIND_PASSTHROUGH,
    KIND_SUBCLASS,
    get_hydration_plan,
)
from iceaxe.hydration.row_access cimport column_position, read_column

cdef int C_PASSTHROUGH = KIND_PASSTHROUGH
cdef int C_EXACT = KIND_EXACT
cdef int C_FLOAT = KIND_FLOAT
cdef int C_ENUM = KIND_ENUM
cdef int C_SUBCLASS = KIND_SUBCLASS
cdef int C_JSON = KIND_JSON
cdef int C_ADAPTER = KIND_ADAPTER
cdef int C_DEFAULT = KIND_DEFAULT

cdef object _object_new = object.__new__
cdef str _ATTR_DICT = "__dict__"
cdef str _ATTR_FIELDS_SET = "__pydantic_fields_set__"
cdef str _ATTR_EXTRA = "__pydantic_extra__"
cdef str _ATTR_PRIVATE = "__pydantic_private__"
cdef str _ATTR_UUID_INT = "int"
cdef str _ATTR_UUID_SAFE = "is_safe"
cdef object _UUID_SAFE_UNKNOWN = SafeUUID.unknown


cdef object cast_uuid(object target, object value):
    """`target(int=value.int)` for a plain UUID subclass, minus UUID.__init__."""
    cdef object instance
    if type(value) is target:
        return value
    if not isinstance(value, UUID):
        return target(str(value))
    instance = _object_new(target)
    PyObject_GenericSetAttr(instance, _ATTR_UUID_INT, value.int)
    PyObject_GenericSetAttr(instance, _ATTR_UUID_SAFE, _UUID_SAFE_UNKNOWN)
    return instance


cdef class FieldDecoder:
    pass


cdef class TableDecoder:
    pass


cdef TableDecoder build_table_decoder(object model, dict positions):
    cdef TableDecoder decoder = TableDecoder()
    cdef FieldDecoder field
    cdef str table_name = model.get_table_name()
    plan = get_hydration_plan(model)

    decoder.model = model
    decoder.fast = plan.fast
    decoder.extra_allowed = plan.extra_allowed
    decoder.fields = []
    decoder.selected = []
    decoder.has_defaults = False
    # Rows of one query set the same fields, so they share a copy-on-write set.
    decoder.shared_fields_set = SharedFieldsSet(plan.fields_set)
    # Copying a dict that already holds every key skips the per-row resizes and
    # key insertions of building __dict__ from empty.
    decoder.dict_template = dict.fromkeys(field.name for field in plan.fields)

    for field_plan in plan.fields:
        info = model.model_fields[field_plan.name]
        field = FieldDecoder()
        field.name = field_plan.name
        field.kind = field_plan.kind
        field.nullable = field_plan.nullable
        field.types = field_plan.types
        field.converter = field_plan.converter
        field.enum_values = field_plan.enum_values
        field.field_info = info
        field.uuid_subclass = field_plan.uuid_subclass
        field.json_decode = info.from_db_value if info.is_json else None

        if field.kind == C_DEFAULT:
            decoder.has_defaults = True
        else:
            field.column = f"{table_name}_{field.name}"
            field.position = column_position(positions, field.column)
            decoder.selected.append(field)
        decoder.fields.append(field)

    return decoder


cdef object _decode_validated(TableDecoder decoder, object row, bint by_position):
    """Build the model through pydantic, matching `Model(**row)` semantics."""
    cdef dict kwargs = {}
    cdef bint all_none = True
    cdef FieldDecoder field
    cdef object value

    for field in decoder.selected:
        value = read_column(row, by_position, field.position, field.column)
        if value is not None:
            all_none = False
            if field.json_decode is not None:
                value = field.json_decode(value)
        kwargs[field.name] = value

    # An unmatched outer join must not construct a model of null fields.
    if all_none:
        return None
    return decoder.model(**kwargs)


cdef object decode_table(TableDecoder decoder, object row, bint by_position):
    if not decoder.fast:
        return _decode_validated(decoder, row, by_position)

    cdef dict data = PyDict_Copy(decoder.dict_template)
    cdef bint all_none = True
    cdef bint ok = True
    cdef FieldDecoder field
    cdef object value, value_type, member, instance

    for field in decoder.fields:
        if field.kind == C_DEFAULT:
            # Filled after the row is known to need an instance.
            continue

        value = read_column(row, by_position, field.position, field.column)

        if value is None:
            if field.kind == C_ADAPTER:
                try:
                    value = field.converter(value)
                except Exception:
                    ok = False
            elif not field.nullable:
                ok = False
            data[field.name] = value
            continue

        all_none = False
        if not ok:
            # The row needs pydantic anyway, and it is not an empty outer join.
            break

        if field.kind == C_EXACT:
            if type(value) not in field.types:
                ok = False
        elif field.kind == C_FLOAT:
            value_type = type(value)
            if value_type is int:
                try:
                    value = float(value)
                except OverflowError:
                    ok = False
            elif value_type is not float:
                ok = False
        elif field.kind == C_ENUM:
            value_type = type(value)
            if value_type is str or value_type is int:
                member = field.enum_values.get(value)
                if member is None:
                    ok = False
                else:
                    value = member
            else:
                ok = False
        elif field.kind == C_SUBCLASS:
            if field.uuid_subclass is not None and type(value) in field.types:
                value = cast_uuid(field.uuid_subclass, value)
            elif type(value) in field.types:
                try:
                    value = field.converter(value)
                except Exception:
                    ok = False
            else:
                ok = False
        elif field.kind == C_JSON or field.kind == C_ADAPTER:
            try:
                value = field.converter(value)
            except Exception:
                ok = False
        # C_PASSTHROUGH keeps the value as-is.

        data[field.name] = value

    if all_none:
        return None
    if not ok:
        # Let pydantic produce the coercion or the ValidationError it would raise.
        return _decode_validated(decoder, row, by_position)

    if decoder.has_defaults:
        for field in decoder.fields:
            if field.kind == C_DEFAULT:
                data[field.name] = field.field_info.get_default(
                    call_default_factory=True
                )

    instance = _object_new(decoder.model)
    PyObject_GenericSetAttr(instance, _ATTR_DICT, data)
    PyObject_GenericSetAttr(instance, _ATTR_FIELDS_SET, decoder.shared_fields_set)
    PyObject_GenericSetAttr(
        instance, _ATTR_EXTRA, {} if decoder.extra_allowed else None
    )
    PyObject_GenericSetAttr(instance, _ATTR_PRIVATE, None)
    return instance
