import pytest
from dbt.tests.adapter.python_model.test_python_model import (
    BasePythonIncrementalTests,
    BasePythonModelTests,
    basic_sql,
    m_1,
    schema_yml,
    second_sql,
)
from dbt.tests.util import run_dbt

basic_python_template = """
import pandas as pd

def model(dbt, _):
    dbt.config(
        materialized='table',
    )
    pdf = pd.DataFrame()
    df =  dbt.ref("my_sql_model")
    df2 = dbt.source('test_source', 'test_table')
    df = df.limit(2)
    return df{extension}
"""

class TestBasePythonModelDuckDBPyRelation(BasePythonModelTests):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": schema_yml,
            "my_sql_model.sql": basic_sql,
            "my_versioned_sql_model_v1.sql": basic_sql,
            "my_python_model.py": basic_python_template.format(extension=""),
            "second_sql_model.sql": second_sql,
        }


class TestBasePythonModelPandasDF(BasePythonModelTests):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": schema_yml,
            "my_sql_model.sql": basic_sql,
            "my_versioned_sql_model_v1.sql": basic_sql,
            "my_python_model.py": basic_python_template.format(extension=".df()"),
            "second_sql_model.sql": second_sql,
        }


incremental_python_template = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key='id')
    df = dbt.ref("m_1")
    if dbt.is_incremental:
        # incremental runs should only apply to part of the data
        df = df.filter("id > 5")
    return df{extension}
"""

# TODO(jwills): figure out why this one doesn't work; I think it's a test utils issue
class TestBasePythonIncremental(BasePythonIncrementalTests):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"models": {"+incremental_strategy": "delete+insert"}}

    @pytest.fixture(scope="class")
    def models(self):
        return {"m_1.sql": m_1, 
                # model returns a Pandas dataframe
                "incremental_pandas.py": incremental_python_template.format(extension=".df()"),
                # model returns a DuckDBPyRelation, which is handled slightly differently, see Environment.run_python_job
                "incremental.py": incremental_python_template.format(extension=""),  }  


    @pytest.mark.parametrize("model_to_test", ["incremental", "incremental_pandas"])
    def test_incremental(self, project, model_to_test):
        # create m_1 and run incremental model the first time
        run_dbt(["run"])
        test_schema_relation = project.adapter.Relation.create(
            database=project.database, schema=project.test_schema
        )
        assert (
            project.run_sql(
                f"select count(*) from {test_schema_relation}.{model_to_test}",
                fetch="one",
            )[0]
            == 5
        )
        # running incremental model again will not cause any changes in the result model
        run_dbt(["run", "-s", model_to_test])
        assert (
            project.run_sql(
                f"select count(*) from {test_schema_relation}.{model_to_test}",
                fetch="one",
            )[0]
            == 5
        )

        # add 3 records with one supposed to be filtered out
        project.run_sql(f"insert into {test_schema_relation}.m_1(id) values (0), (6), (7)")

        run_dbt(["run", "-s", model_to_test])
        # validate that incremental model would correctly add 2 valid records to result model
        assert (
            project.run_sql(
                f"select count(*) from {test_schema_relation}.{model_to_test}",
                fetch="one",
            )[0]
            == 7
        )
        # the staging table of each incremental run must not be left behind
        leftover_tables = project.run_sql(
            "select table_name from duckdb_tables() "
            f"where starts_with(table_name, '{model_to_test}__dbt_tmp')",
            fetch="all",
        )
        assert leftover_tables == []


empty_upstream_model_python = """
def model(dbt, con):
    dbt.config(
        materialized='table',
    )
    return con.query("select 'a'::varchar as a, 0::boolean as b limit 0")
"""


class TestEmptyPythonModel:
    """
    This test ensures that Python models returning a DuckDBPyRelation are materialized
    with the correct schema, even when empty. I.e. ensure pyarrow is being used instead
    of pandas.
    """

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_model.py": empty_upstream_model_python,
        }

    def test_run(self, project):
        run_dbt(["run"])
        # Scope to this test's schema: on MotherDuck, system.information_schema spans
        # every database, including ones that concurrent CI jobs are writing to
        result = project.run_sql(
            f"""
            select column_name, data_type from system.information_schema.columns
            where table_schema='{project.test_schema}' and table_name='upstream_model'
            order by column_name
            """,
            fetch="all",
        )
        assert result == [("a", "VARCHAR"), ("b", "BOOLEAN")]

temp_upstream_model_python = """
def model(dbt, con):
    dbt.config(
        materialized='table',
    )
    con.execute("create temp table t(a int)")
    return con.table("t")
"""


class TestTempTablePythonModel:
    """
    This test ensures that Python models returning a DuckDBPyRelation based
    on a temporary duckdb table can still be materialized
    """

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_model.py": temp_upstream_model_python,
        }
    
    def test_run(self, project):
        run_dbt(["run"])

python_pyarrow_table_model = """
import pyarrow as pa

def model(dbt, con):
    return pa.Table.from_pydict({"a": [1,2,3]})
"""

python_pyarrow_dataset_model = """
import pyarrow as pa
import pyarrow.dataset as ds

def model(dbt, con):
    return ds.dataset(pa.Table.from_pydict({"b": [4, 5, 6]}))
"""


class TestMultiThreadedImports:
    """
    This test ensures that multiple pyarrow models can run concurrently with threads > 1
    and not suffer import issues.
    """

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "model_table1.py": python_pyarrow_table_model,
            "model_table2.py": python_pyarrow_table_model,
            "model_table3.py": python_pyarrow_table_model,
            "model_dataset1.py": python_pyarrow_dataset_model,
            "model_dataset2.py": python_pyarrow_dataset_model,
            "model_dataset3.py": python_pyarrow_dataset_model,
        }

    def test_run(self, project):
        run_dbt(["run"])


failed_schema_change_python = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key="id", on_schema_change="fail")
    df = dbt.ref("m_1")
    if dbt.is_incremental:
        df = df.project("id, id * 10 as extra")
    return df{extension}
"""

failed_dml_python = """
def model(dbt, session):
    dbt.config(
        materialized="incremental",
        unique_key="id",
        incremental_strategy="delete+insert",
        on_schema_change="ignore",
    )
    if dbt.is_incremental:
        return session.sql("select 1::int as id, 'not_an_int'::varchar as val")
    return session.sql("select 1::int as id, 10::int as val")
"""


class TestFailedPythonIncrementalCleanup:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "m_1.sql": m_1,
            "failed_schema_rel.py": failed_schema_change_python.format(extension=""),
            "failed_schema_df.py": failed_schema_change_python.format(extension=".df()"),
            "failed_dml_rel.py": failed_dml_python,
        }

    @pytest.mark.parametrize("model_name", ["failed_schema_rel", "failed_schema_df"])
    def test_failed_schema_change_cleans_staging_table(self, project, model_name):
        run_dbt(["run", "-s", "m_1", model_name])
        for _ in range(2):
            run_dbt(["run", "-s", model_name], expect_pass=False)
            leftover = project.run_sql(
                "select table_name from duckdb_tables() "
                f"where starts_with(table_name, '{model_name}__dbt_tmp')",
                fetch="all",
            )
            assert leftover == []
        run_dbt(["run", "-s", model_name, "--full-refresh"])
        leftover = project.run_sql(
            "select table_name from duckdb_tables() "
            f"where starts_with(table_name, '{model_name}__dbt_tmp')",
            fetch="all",
        )
        assert leftover == []

    def test_failed_dml_cleans_staging_table(self, project):
        run_dbt(["run", "-s", "failed_dml_rel"])
        run_dbt(["run", "-s", "failed_dml_rel"], expect_pass=False)
        leftover = project.run_sql(
            "select table_name from duckdb_tables() "
            "where starts_with(table_name, 'failed_dml_rel__dbt_tmp')",
            fetch="all",
        )
        assert leftover == []
