import pytest

from dbt.adapters.duckdb.credentials import Attachment
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments import Environment
from dbt.adapters.duckdb.environments.local import LocalEnvironment


def test_initialize_db_applies_global_settings_to_the_whole_database():
    # a plain SET integer_division stays on the connection that ran it
    creds = DuckDBCredentials(settings={"integer_division": "true"})
    conn = Environment.initialize_db(creds)

    assert conn.cursor().execute("SELECT 7 / 2").fetchone() == (3,)


@pytest.mark.requires_ducklake
def test_setting_of_an_extension_loaded_by_attach_is_still_applied(tmp_path):
    # ducklake_max_retry_count does not exist until the attach loads ducklake
    creds = DuckDBCredentials(
        attach=[Attachment(path=f"ducklake:{tmp_path}/lake.ducklake", alias="lake")],
        settings={"ducklake_max_retry_count": "42"},
    )
    env = LocalEnvironment(creds)
    cursor = env.handle().cursor()

    cursor.execute("SELECT current_setting('ducklake_max_retry_count')")
    assert cursor.fetchone() == (42,)
    env.close()
