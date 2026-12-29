import os
import tempfile

import duckdb
import pytest

from dbt.adapters.duckdb import DuckDBConnectionManager
from dbt.adapters.duckdb.relation import DuckDBRelation
from dbt.tests.util import run_dbt

incremental_model_sql = """
    {{ config(materialized='incremental', unique_key='id', database='remote_cat') }}
    select 1 as id, 'a' as val
    {% if is_incremental() %}
    union all select 2, 'b'
    {% endif %}
"""


def _attached_catalog_state(attach_path):
    DuckDBConnectionManager.close_all_connections()
    db = duckdb.connect(attach_path, read_only=True)
    try:
        schemas = {
            row[0]
            for row in db.execute("select schema_name from information_schema.schemata").fetchall()
        }
        temp_tables = db.execute(
            "select table_name from information_schema.tables where table_schema = 'dbt_temp'"
        ).fetchall()
        rows = db.execute("select id, val from main.inc_model order by id").fetchall()
    finally:
        db.close()
    return schemas, temp_tables, rows


def _run_log(logs_dir):
    with open(os.path.join(str(logs_dir), "dbt.log")) as f:
        return f.read().lower()


@pytest.mark.skip_profile(
    "md",
    reason="Attaches a local DuckDB file using a custom profile without MotherDuck credentials",
)
class TestRemoteTempSchemaOptIn:
    """An attached catalog opted in with the `uses_remote_temp_schema` capability stages
    incremental models through a dbt_temp schema in that catalog instead of
    a local temporary table, and cleans the staging table up afterwards."""

    @pytest.fixture(scope="class")
    def attach_test_db(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "remote_cat.duckdb")
            duckdb.connect(path).close()
            yield path

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, attach_test_db):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "attach": [
                            {
                                "path": attach_test_db,
                                "alias": "remote_cat",
                                "capabilities": {"uses_remote_temp_schema": True},
                            }
                        ],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {"inc_model.sql": incremental_model_sql}

    def test_remote_temp_staging(self, project, attach_test_db, logs_dir):
        relation = DuckDBRelation.create(
            database="remote_cat", schema="main", identifier="inc_model"
        )
        assert project.adapter.catalog_capabilities(relation).uses_remote_temp_schema is True

        results = run_dbt()
        assert len(results) == 1

        # second run exercises the incremental staging path
        results = run_dbt()
        assert len(results) == 1

        log = _run_log(logs_dir)
        assert "dbt_temp" in log
        assert "create temporary table" not in log

        schemas, temp_tables, rows = _attached_catalog_state(attach_test_db)
        assert "dbt_temp" in schemas
        assert temp_tables == []  # staging table cleaned up
        assert rows == [(1, "a"), (2, "b")]


@pytest.mark.skip_profile(
    "md",
    reason="Attaches a local DuckDB file using a custom profile without MotherDuck credentials",
)
class TestRemoteTempSchemaDefault:
    """Without the opt-in, an attached catalog keeps staging incremental
    models through a local temporary table."""

    @pytest.fixture(scope="class")
    def attach_test_db(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "remote_cat.duckdb")
            duckdb.connect(path).close()
            yield path

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, attach_test_db):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "attach": [{"path": attach_test_db, "alias": "remote_cat"}],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {"inc_model.sql": incremental_model_sql}

    def test_local_temp_staging(self, project, attach_test_db, logs_dir):
        relation = DuckDBRelation.create(
            database="remote_cat", schema="main", identifier="inc_model"
        )
        assert project.adapter.catalog_capabilities(relation).uses_remote_temp_schema is False

        results = run_dbt()
        assert len(results) == 1

        results = run_dbt()
        assert len(results) == 1

        log = _run_log(logs_dir)
        assert "create temporary table" in log
        assert "dbt_temp" not in log

        schemas, temp_tables, rows = _attached_catalog_state(attach_test_db)
        assert "dbt_temp" not in schemas
        assert rows == [(1, "a"), (2, "b")]


@pytest.mark.skip_profile(
    "md",
    reason="Attaches a local DuckDB file using a custom profile without MotherDuck credentials",
)
class TestRemoteTempSchemaDisableTransactions:
    """Remote temp staging creation and cleanup respect
    `disable_transactions` (autocommit catalogs)."""

    @pytest.fixture(scope="class")
    def attach_test_db(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "remote_cat.duckdb")
            duckdb.connect(path).close()
            yield path

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, attach_test_db):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "disable_transactions": True,
                        "attach": [
                            {
                                "path": attach_test_db,
                                "alias": "remote_cat",
                                "capabilities": {"uses_remote_temp_schema": True},
                            }
                        ],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {"inc_model.sql": incremental_model_sql}

    def test_remote_temp_staging_autocommit(self, project, attach_test_db):
        results = run_dbt()
        assert len(results) == 1

        results = run_dbt()
        assert len(results) == 1

        schemas, temp_tables, rows = _attached_catalog_state(attach_test_db)
        assert "dbt_temp" in schemas
        assert temp_tables == []  # staging table cleaned up
        assert rows == [(1, "a"), (2, "b")]
