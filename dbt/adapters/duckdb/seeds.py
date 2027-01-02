import math
from typing import Any
from typing import Callable
from typing import Iterator
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import agate

# Chunk size for columnar UNNEST(?) inserts. Keeps memory and per-statement
# parameter payloads bounded for very large seeds and remote catalogs (e.g. MotherDuck)
# while issuing a single statement for typical seeds.
DEFAULT_COLUMNAR_BATCH_SIZE = 50_000


def seed_integer_type(agate_table: "agate.Table", col_idx: int) -> str:
    """Return the narrowest of INTEGER, BIGINT and HUGEINT that holds a whole-number column.

    dbt's default is always `integer`, which is 4 bytes in DuckDB, so a seed with a phone
    number or an epoch in milliseconds could not be loaded.
    """
    # Number columns may also hold NaN and Infinity, which have no integer type
    values = [
        int(value)
        for value in agate_table.columns[col_idx].values()
        if value is not None and math.isfinite(value)
    ]
    if not values or (min(values) >= -(2**31) and max(values) < 2**31):
        return "integer"
    if min(values) >= -(2**63) and max(values) < 2**63:
        return "bigint"
    return "hugeint"


def build_columnar_insert_sql(relation_sql: str, cols_sql: str, num_columns: int) -> str:
    """Build an INSERT ... SELECT UNNEST(?), ... statement for columnar loading."""
    if num_columns <= 0:
        raise ValueError("num_columns must be positive")
    unnests = ", ".join(["UNNEST(?)"] * num_columns)
    return f"insert into {relation_sql} ({cols_sql}) select {unnests}"


def iter_columnar_batches(
    agate_table: "agate.Table",
    batch_size: int = DEFAULT_COLUMNAR_BATCH_SIZE,
) -> Iterator[list[list[Any]]]:
    """Yield per-column Python lists for each row batch of an agate.Table.

    Number (Decimal) and DateTime columns are stringified per cell:
    - For Number, DuckDB infers a single homogeneous DECIMAL(w, s) element type
      from a Python list of Decimals, which can truncate mixed-scale values
      (e.g. [Decimal('1e24'), Decimal('1e-24')]); passing strings preserves full
      precision via DuckDB's target-column cast, avoids DuckDB 1.4.x Decimal
      binding bugs on scientific notation and -Infinity, and is faster to bind.
    - For DateTime, stringifying preserves ISO timezone offsets cleanly.
    """
    import agate

    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    rows = agate_table.rows
    if not rows or not agate_table.column_names:
        return

    stringify_cols = [
        isinstance(column.data_type, (agate.Number, agate.DateTime))
        for column in agate_table.columns
    ]

    for start in range(0, len(rows), batch_size):
        chunk = rows[start : start + batch_size]
        bindings: list[list[Any]] = []
        for should_stringify, col_values in zip(stringify_cols, zip(*chunk)):
            if should_stringify:
                bindings.append([None if v is None else str(v) for v in col_values])
            else:
                bindings.append(list(col_values))
        yield bindings


def load_agate_table_columnar(
    relation_sql: str,
    cols_sql: str,
    agate_table: "agate.Table",
    *,
    execute_batch: Callable[[str, list[list[Any]]], Any],
    batch_size: int = DEFAULT_COLUMNAR_BATCH_SIZE,
) -> str:
    """Load all rows of `agate_table` into `relation_sql` using columnar UNNEST(?) batches."""
    if not agate_table.rows or not agate_table.column_names:
        return ""

    sql = build_columnar_insert_sql(relation_sql, cols_sql, len(agate_table.column_names))
    for bindings in iter_columnar_batches(agate_table, batch_size=batch_size):
        execute_batch(sql, bindings)
    return sql
