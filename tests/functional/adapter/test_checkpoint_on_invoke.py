import os

import pytest
from dbt.tests.util import run_dbt

model_sql = """
{{ config(materialized='table') }}
select 1 as id, 'main' as note
"""


@pytest.mark.skip_profile(
    "memory",
    "nightly",
    "md",
    reason="CHECKPOINT WAL verification requires a local file-backed DuckDB database",
)
@pytest.mark.skip_database_type(
    "ducklake", reason="CHECKPOINT WAL verification only covers native DuckDB files"
)
class TestCheckpointOnInvoke:
    @pytest.fixture(scope="class")
    def models(self):
        return {"model.sql": model_sql}

    def test_no_wal_after_two_invocations(self, project, dbt_profile_target):
        results = run_dbt()
        assert len(results) == 1
        results = run_dbt()
        assert len(results) == 1
        # Each invocation checkpoints, so no .wal file is left.
        db_path = dbt_profile_target["path"]
        assert not os.path.exists(db_path + ".wal")
