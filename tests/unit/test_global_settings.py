import duckdb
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


@pytest.mark.parametrize(
    "settings",
    [
        {"enable_external_access": False},
        {"enable_external_access": False, "lock_configuration": True},
        {"disabled_filesystems": "LocalFileSystem"},
    ],
)
def test_global_restrictions_apply_after_configured_attachments(tmp_path, settings):
    path = str(tmp_path / "other.duckdb")
    with duckdb.connect(path) as other:
        other.execute("CREATE TABLE t AS SELECT 7 AS x")

    creds = DuckDBCredentials(
        attach=[Attachment(path=path, alias="other", read_only=True)],
        settings=settings,
    )
    env = LocalEnvironment(creds)
    try:
        assert env.handle().cursor().execute("SELECT x FROM other.t").fetchone() == (7,)
        cursor = env.handle().cursor()
        locked = cursor.execute("SELECT current_setting('lock_configuration')").fetchone()
        assert locked == (settings.get("lock_configuration", False),)
        with pytest.raises(duckdb.PermissionException):
            cursor.execute(Attachment(path=str(tmp_path / "extra.duckdb")).to_sql())
    finally:
        env.close()


@pytest.mark.requires_ducklake
def test_initialize_db_applies_global_settings_of_extensions_loaded_by_attach(tmp_path):
    # ducklake_max_retry_count does not exist until the attach loads ducklake
    creds = DuckDBCredentials(
        attach=[Attachment(path=f"ducklake:{tmp_path}/lake.ducklake", alias="lake")],
        settings={"ducklake_max_retry_count": "42"},
    )
    with Environment.initialize_db(creds) as conn:
        cursor = conn.cursor()
        cursor.execute("SELECT current_setting('ducklake_max_retry_count')")
        assert cursor.fetchone() == (42,)
