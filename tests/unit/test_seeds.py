import datetime
from decimal import Decimal

import agate
import duckdb
import pytest
from dbt_common.clients import agate_helper

from dbt.adapters.duckdb.impl import DuckDBAdapter
from dbt.adapters.duckdb.seeds import build_columnar_insert_sql
from dbt.adapters.duckdb.seeds import iter_columnar_batches
from dbt.adapters.duckdb.seeds import load_agate_table_columnar


def test_build_columnar_insert_sql():
    sql = build_columnar_insert_sql('"main"."my_seed"', '"id", "name", "amount"', 3)
    assert (
        sql
        == 'insert into "main"."my_seed" ("id", "name", "amount") select UNNEST(?), UNNEST(?), UNNEST(?)'
    )

    with pytest.raises(ValueError, match="positive"):
        build_columnar_insert_sql('"main"."my_seed"', "", 0)


def test_iter_columnar_batches_validation_and_empty():
    empty = agate.Table([], column_names=["a", "b"])
    assert list(iter_columnar_batches(empty)) == []

    with pytest.raises(ValueError, match="positive"):
        list(iter_columnar_batches(empty, batch_size=0))


def test_iter_columnar_batches_chunking_and_type_conversion():
    table = agate.Table(
        rows=[
            (
                1,
                Decimal("10.5"),
                True,
                datetime.date(2024, 1, 1),
                datetime.datetime(2024, 1, 1, 12, 0),
                "a",
            ),
            (2, None, None, None, None, None),
            (
                3,
                Decimal("1e-24"),
                False,
                datetime.date(2024, 1, 2),
                datetime.datetime(2024, 1, 2, 12, 30, tzinfo=datetime.timezone.utc),
                "c",
            ),
        ],
        column_names=["id", "amt", "flag", "d", "ts", "txt"],
        column_types=[
            agate_helper.Integer(),
            agate.Number(),
            agate.Boolean(),
            agate.Date(),
            agate_helper.ISODateTime(),
            agate.Text(),
        ],
    )

    batches = list(iter_columnar_batches(table, batch_size=2))
    assert len(batches) == 2

    assert batches[0] == [
        [1, 2],
        ["10.5", None],
        [True, None],
        [datetime.date(2024, 1, 1), None],
        ["2024-01-01 12:00:00", None],
        ["a", None],
    ]
    assert batches[1] == [
        [3],
        ["1E-24"],
        [False],
        [datetime.date(2024, 1, 2)],
        ["2024-01-02 12:30:00+00:00"],
        ["c"],
    ]


def test_load_agate_table_columnar_empty_is_noop():
    calls = []
    empty = agate.Table([], column_names=["a"])
    sql = load_agate_table_columnar(
        '"main"."t"',
        '"a"',
        empty,
        execute_batch=lambda s, b: calls.append((s, b)),
    )
    assert sql == ""
    assert calls == []


def test_load_agate_table_columnar_mixed_extreme_decimals_and_all_nulls():
    con = duckdb.connect(":memory:", config={"enable_external_access": False})
    con.execute(
        """
        CREATE TABLE t (
            sci INTEGER,
            x DOUBLE,
            special DOUBLE,
            all_null_int INTEGER,
            all_null_date DATE,
            all_null_arr INTEGER[],
            all_null_struct STRUCT(a INT)
        )
        """
    )
    table = agate.Table(
        rows=[
            (Decimal("1e5"), Decimal("1e24"), Decimal("-Infinity"), None, None, None, None),
            (Decimal("2e5"), Decimal("1e-24"), Decimal("Infinity"), None, None, None, None),
        ],
        column_names=[
            "sci",
            "x",
            "special",
            "all_null_int",
            "all_null_date",
            "all_null_arr",
            "all_null_struct",
        ],
        column_types=[
            agate.Number(),
            agate.Number(),
            agate.Number(),
            agate_helper.Integer(),
            agate.Date(),
            agate.Text(),
            agate.Text(),
        ],
    )

    sql = load_agate_table_columnar(
        "t",
        "sci, x, special, all_null_int, all_null_date, all_null_arr, all_null_struct",
        table,
        execute_batch=lambda s, b: con.execute(s, b),
        batch_size=1,
    )
    assert sql.startswith("insert into t")
    rows = con.execute("SELECT * FROM t ORDER BY sci").fetchall()
    assert rows == [
        (100000, 1e24, float("-inf"), None, None, None, None),
        (200000, 1e-24, float("inf"), None, None, None, None),
    ]


@pytest.mark.parametrize("column_type", [agate_helper.Integer(), agate.Number()])
@pytest.mark.parametrize(
    "values, expected",
    [
        ([1, None], "integer"),
        ([None, None], "integer"),
        ([-2147483648, 2147483647], "integer"),
        ([1, 2147483648], "bigint"),
        ([-2147483649], "bigint"),
        ([-9223372036854775808, 9223372036854775807], "bigint"),
        ([9223372036854775808], "hugeint"),
        ([-9223372036854775809], "hugeint"),
    ],
)
def test_whole_number_column_type_fits_its_values(column_type, values, expected):
    table = agate.Table([(v,) for v in values], ["n"], [column_type])
    assert DuckDBAdapter.convert_type(table, 0) == expected


def test_number_column_type_with_decimals_and_special_values():
    table = agate.Table(
        [("1.5", "NaN"), ("3000000000", "3000000000"), (None, "Infinity")],
        ["fraction", "special"],
        [agate.Number(), agate.Number()],
    )
    assert DuckDBAdapter.convert_type(table, 0) == "float8"
    assert DuckDBAdapter.convert_type(table, 1) == "bigint"
