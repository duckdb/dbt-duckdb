from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments import Environment


def test_initialize_db_applies_global_settings_to_the_whole_database():
    # a plain SET integer_division stays on the connection that ran it
    creds = DuckDBCredentials(settings={"integer_division": "true"})
    conn = Environment.initialize_db(creds)

    assert conn.cursor().execute("SELECT 7 / 2").fetchone() == (3,)
