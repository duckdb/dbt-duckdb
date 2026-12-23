import datetime
from decimal import Decimal

import agate
import duckdb
import pytest
from dbt_common.clients import agate_helper

from dbt.adapters.duckdb.seeds import build_columnar_insert_sql
from dbt.adapters.duckdb.seeds import build_rowwise_insert_sql
from dbt.adapters.duckdb.seeds import iter_columnar_batches
from dbt.adapters.duckdb.seeds import load_agate_table_columnar
from dbt.adapters.duckdb.seeds import load_agate_table_rowwise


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
            x DOUBLE,
            all_null_int INTEGER,
            all_null_date DATE,
            all_null_arr INTEGER[],
            all_null_struct STRUCT(a INT)
        )
        """
    )
    table = agate.Table(
        rows=[
            (Decimal("1e24"), None, None, None, None),
            (Decimal("1e-24"), None, None, None, None),
        ],
        column_names=["x", "all_null_int", "all_null_date", "all_null_arr", "all_null_struct"],
        column_types=[
            agate.Number(),
            agate_helper.Integer(),
            agate.Date(),
            agate.Text(),
            agate.Text(),
        ],
    )

    sql = load_agate_table_columnar(
        "t",
        "x, all_null_int, all_null_date, all_null_arr, all_null_struct",
        table,
        execute_batch=lambda s, b: con.execute(s, b),
        batch_size=1,
    )
    assert sql.startswith("insert into t")
    rows = con.execute("SELECT * FROM t").fetchall()
    assert rows == [
        (1e24, None, None, None, None),
        (1e-24, None, None, None, None),
    ]


def test_load_agate_table_rowwise_stringifies_numbers_and_batches():
    assert (
        build_rowwise_insert_sql('"main"."t"', '"a", "b"', 2, 2)
        == 'insert into "main"."t" ("a", "b") values (?, ?), (?, ?)'
    )

    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE t (sci INTEGER, extreme DOUBLE, special DOUBLE)")
    table = agate.Table(
        rows=[
            (Decimal("1e5"), Decimal("1e24"), Decimal("-Infinity")),
            (Decimal("2e5"), Decimal("1e-24"), None),
        ],
        column_names=["sci", "extreme", "special"],
        column_types=[agate.Number(), agate.Number(), agate.Number()],
    )

    calls = []
    sql = load_agate_table_rowwise(
        "t",
        "sci, extreme, special",
        table,
        execute_batch=lambda s, b: (calls.append((s, b)), con.execute(s, b)),
        batch_size=1,
    )
    assert sql == "insert into t (sci, extreme, special) values (?, ?, ?)"
    assert len(calls) == 2
    assert calls[0][1] == ["1E+5", "1E+24", "-Infinity"]
    assert calls[1][1] == ["2E+5", "1E-24", None]
    assert con.execute("SELECT * FROM t ORDER BY sci").fetchall() == [
        (100000, 1e24, float("-inf")),
        (200000, 1e-24, None),
    ]
