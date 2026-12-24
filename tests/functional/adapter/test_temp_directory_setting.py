"""
https://github.com/duckdb/dbt-duckdb/issues/1017: with temp_directory under `settings`,
every model after the first query that spills to disk failed with "Cannot switch
temporary directory after the current one has been used".
"""

import copy

import duckdb
import pytest
from packaging.version import Version
from dbt.tests.util import run_dbt

A_SPILL = """
{{ config(materialized='table') }}
select count(*) as n from (select distinct hash(i) as h from range(20000000) t(i))
"""

B_AFTER = """
{{ config(materialized='table') }}
select n from {{ ref('a_spill') }}
"""

C_TEMP_DIRECTORY = """
{{ config(materialized='table') }}
-- depends_on: {{ ref('b_after') }}
select current_setting('temp_directory') as temp_directory
"""

D_SEARCH_PATH = """
{{ config(materialized='table') }}
-- depends_on: {{ ref('b_after') }}
select current_setting('search_path') as search_path
"""

# the batch reader is still open on the model's connection while it is written out
E_BATCH_READER = """
def model(dbt, session):
    dbt.config(materialized="table")
    return dbt.ref("b_after").fetch_record_batch(1)
"""


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("1.5.0"),
    reason="100MB memory_limit spill test OOMs on DuckDB 1.4.0",
)
@pytest.mark.skip_profile(
    "md", reason="Tests local disk spill via temp_directory and memory_limit settings"
)
class TestTempDirectorySettingAfterSpill:
    @pytest.fixture(scope="class")
    def temp_directory(self, tmp_path_factory):
        return str(tmp_path_factory.mktemp("spill"))

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, temp_directory):
        target = copy.deepcopy(dbt_profile_target)
        # capitals: DuckDB setting names are case-insensitive
        target["settings"] = {
            "TEMP_DIRECTORY": temp_directory,
            "memory_limit": "100MB",
            "search_path": "main",
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "a_spill.sql": A_SPILL,
            "b_after.sql": B_AFTER,
            "c_temp_directory.sql": C_TEMP_DIRECTORY,
            "d_search_path.sql": D_SEARCH_PATH,
            "e_batch_reader.py": E_BATCH_READER,
        }

    def test_models_build_after_a_spill(self, project, temp_directory):
        assert len(run_dbt(["run"])) == 5

        assert project.run_sql(
            "select temp_directory from {schema}.c_temp_directory", fetch="one"
        ) == (temp_directory,)

        # search_path is a LOCAL setting, so each new cursor still has to set it
        assert project.run_sql(
            "select search_path from {schema}.d_search_path", fetch="one"
        ) == ("main",)

        assert project.run_sql("select n from {schema}.e_batch_reader", fetch="one") == (20000000,)
