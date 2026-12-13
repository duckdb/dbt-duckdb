import duckdb
import pytest

from dbt.tests.util import run_dbt


class TestRowsAffected:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "items.sql": """
                {{ config(materialized='incremental', incremental_strategy='append') }}
                select id from range({{ var('limit_id', 3) }}) t(id)
                {% if is_incremental() %}
                where id > (select max(id) from {{ this }})
                {% endif %}
            """
        }

    @pytest.mark.skip_profile(
        "md", reason="MotherDuck affected-row reporting has not been verified"
    )
    def test_run_counts_created_and_appended_rows(self, project):
        with duckdb.connect() as cursor:
            cursor.execute("create table rowcount_probe as select 1")
            if cursor.rowcount < 0:
                pytest.skip("This DuckDB version does not expose DML counts via rowcount")

        full_refresh = run_dbt(["run", "--full-refresh"])[0]
        assert full_refresh.adapter_response["rows_affected"] == 3

        incremental_args = ["run", "--vars", '{"limit_id": 5}']
        appended = run_dbt(incremental_args)[0]
        assert appended.adapter_response["rows_affected"] == 2

        no_new_rows = run_dbt(incremental_args)[0]
        assert no_new_rows.adapter_response["rows_affected"] == 0
