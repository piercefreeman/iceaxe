"""
Turning database rows into `TableBase` instances.

- `plan`: per-model analysis of which fields can skip pydantic validation.
- `row_access`: shared Cython helpers for reading columns from a row.
- `table_decoder`: the Cython per-row decoders that apply a plan.

`iceaxe.session_optimized.optimize_exec_casting` is the entry point that ties
these together for a SELECT.
"""

from iceaxe.hydration.plan import (
    HydrationPlan as HydrationPlan,
    build_hydration_plan as build_hydration_plan,
    fast_hydration_enabled as fast_hydration_enabled,
    get_hydration_plan as get_hydration_plan,
    set_fast_hydration as set_fast_hydration,
)
