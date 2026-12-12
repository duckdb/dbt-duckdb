from types import SimpleNamespace

import duckdb
import pytest

from dbt.adapters.duckdb.connections import DuckDBConnectionManager


@pytest.mark.parametrize("count", [0, 3])
def test_response_includes_nonnegative_rowcount(count):
    response = DuckDBConnectionManager.get_response(SimpleNamespace(rowcount=count))
    assert response.rows_affected == count
    assert str(response) == f"OK {count}"


@pytest.mark.parametrize("cursor", [SimpleNamespace(rowcount=-1), SimpleNamespace()])
def test_response_preserves_unknown_rowcount(cursor):
    response = DuckDBConnectionManager.get_response(cursor)
    assert response.rows_affected is None
    assert str(response) == "OK"


@pytest.mark.parametrize(
    "sql",
    [
        "select id as Count from items order by id",
        "insert into items values (1), (2) returning id as Count",
    ],
)
def test_response_does_not_consume_query_results(sql):
    with duckdb.connect() as cursor:
        cursor.execute("create table items as select * from (values (1), (2)) t(id)")
        cursor.execute(sql)
        response = DuckDBConnectionManager.get_response(cursor)
        assert response.rows_affected is None
        assert cursor.fetchall() == [(1,), (2,)]
