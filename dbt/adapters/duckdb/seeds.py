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


def build_columnar_insert_sql(relation_sql: str, cols_sql: str, num_columns: int) -> str:
    """Build an INSERT ... SELECT UNNEST(?), ... statement for columnar loading."""
    if num_columns <= 0:
        raise ValueError("num_columns must be positive")
    unnests = ", ".join(["UNNEST(?)"] * num_columns)
    return f"insert into {relation_sql} ({cols_sql}) select {unnests}"


def build_rowwise_insert_sql(
    relation_sql: str, cols_sql: str, num_columns: int, num_rows: int
) -> str:
    """Build a row-wise INSERT ... VALUES (?, ...), ... statement."""
    if num_columns <= 0:
        raise ValueError("num_columns must be positive")
    if num_rows <= 0:
        raise ValueError("num_rows must be positive")
    row_placeholders = "(" + ", ".join(["?"] * num_columns) + ")"
    values_sql = ", ".join([row_placeholders] * num_rows)
    return f"insert into {relation_sql} ({cols_sql}) values {values_sql}"


def _stringify_column_flags(agate_table: "agate.Table") -> list[bool]:
    import agate

    return [
        isinstance(column.data_type, (agate.Number, agate.DateTime))
        for column in agate_table.columns
    ]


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
    - For DateTime, stringifying matches convert_datetimes_to_strs, preserving
      ISO timezone offsets cleanly.
    """
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    rows = agate_table.rows
    if not rows or not agate_table.column_names:
        return

    stringify_cols = _stringify_column_flags(agate_table)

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


def load_agate_table_rowwise(
    relation_sql: str,
    cols_sql: str,
    agate_table: "agate.Table",
    *,
    execute_batch: Callable[[str, list[Any]], Any],
    batch_size: int,
) -> str:
    """Load all rows of `agate_table` using row-wise INSERT ... VALUES (?, ...) batches."""
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    rows = agate_table.rows
    num_columns = len(agate_table.column_names)
    if not rows or num_columns == 0:
        return ""

    stringify_cols = _stringify_column_flags(agate_table)
    first_sql = ""
    for start in range(0, len(rows), batch_size):
        chunk = rows[start : start + batch_size]
        sql = build_rowwise_insert_sql(relation_sql, cols_sql, num_columns, len(chunk))
        bindings: list[Any] = []
        for row in chunk:
            for should_stringify, value in zip(stringify_cols, row):
                bindings.append(
                    None if value is None else (str(value) if should_stringify else value)
                )
        execute_batch(sql, bindings)
        if not first_sql:
            first_sql = sql
    return first_sql
