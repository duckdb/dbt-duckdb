from types import SimpleNamespace

import pytest

from dbt.adapters.duckdb.relation import DuckDBRelation


def render(external_location):
    source = SimpleNamespace(
        resource_type="source",
        database="db",
        schema="main",
        identifier="events",
        name="events",
        source_name="files",
        quoting_dict={},
        config=None,
        meta={"external_location": external_location},
        tags=[],
        catalog_name=None,
    )
    quoting = SimpleNamespace(quoting={})
    return DuckDBRelation.create_from_source(quoting, source).render()


@pytest.mark.parametrize(
    "path",
    [
        "data/events.csv",
        "data/events (1).csv",
        "events (1).csv",
        "events(1)_final.csv",
        "sales (1) final.csv",
        "events (1)/sub dir/data.csv",
        "events (1)/2024/*.parquet",
        "/data (old)/events.csv",
        "C:\\Program Files (x86)\\events.csv",
        "s3://bucket/events (1).parquet",
        "https://example.com/events (1)",
    ],
)
def test_path_is_quoted(path):
    assert render(path) == f"'{path}'"


def test_quote_in_path_with_parentheses_is_escaped():
    assert render("o'brien/events (1).csv") == "'o''brien/events (1).csv'"


@pytest.mark.parametrize(
    "sql",
    [
        "'data/events (1).csv'",
        "read_csv('data/events (1).csv')",
        "read_csv ('events.csv', delim = ';') as t(a, b)",
        "read_parquet(['s3://bucket/a.parquet', 's3://bucket/b.parquet'])",
        "main.my_function('events.csv')",
        "main.other join 'data/a.csv' using (id)",
        "/* comment */ read_csv('a.csv')",
        "(select * from 'data/events.csv' where value / 2 > 1)",
        "read_csv('a.csv') join main.other using (id)",
        "read_csv('a.csv') positional join main.other",
        "lake.main.events at (version => 1)",
        '"data/events.csv" tablesample (10 percent)',
    ],
)
def test_sql_is_not_quoted(sql):
    assert render(sql) == sql
