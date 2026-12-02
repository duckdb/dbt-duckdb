import os

import pytest
from dbt.tests.util import run_dbt

model_sql = """
{{ config(materialized='table') }}
select 1 as id, 'main' as note
"""


@pytest.mark.skip_profile("memory", "nightly", "buenavista", "md")
class TestCheckpointOnInvoke:
    @pytest.fixture(scope="class")
    def models(self):
        return {"model.sql": model_sql}

    def test_no_wal_after_two_invocations(self, project, dbt_profile_target, database_type):
        # No .wal file exists for a DuckLake catalog.
        if database_type == "ducklake":
            pytest.skip("checkpoint only covers native DuckDB files")
        results = run_dbt()
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1
        # Each invocation checkpoints, so no .wal file is left.
        db_path = dbt_profile_target["path"]
        assert not os.path.exists(db_path + ".wal")
