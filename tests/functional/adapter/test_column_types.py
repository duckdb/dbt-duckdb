from dbt.tests.adapter.column_types.test_column_types import BasePostgresColumnTypes


class TestColumnTypes(BasePostgresColumnTypes):
    """DuckDB has every type the Postgres version of this suite checks."""
