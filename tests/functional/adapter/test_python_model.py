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

from dbt.adapters.duckdb.connections import DuckDBConnectionManager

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
        assert staging_tables(project, model_to_test) == []


def staging_tables(project, model):
    # Local staging is <model>__dbt_tmp<timestamp> in the default schema and remote
    # temp staging is <model>__<id> in the temp schema, so the schema is not filtered
    return project.run_sql(
        "select schema_name, table_name from duckdb_tables() "
        f"where database_name = '{project.database}' "
        f"and starts_with(table_name, '{model}__')",
        fetch="all",
    )


def row_count(project, model):
    relation = project.adapter.Relation.create(
        database=project.database, schema=project.test_schema, identifier=model
    )
    return project.run_sql(f"select count(*) from {relation}", fetch="one")[0]


rejected_schema_change_python_template = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key="id", on_schema_change="fail")
    df = dbt.ref("m_1")
    if dbt.is_incremental:
        df = df.project("id, id * 10 as extra")
    return df{extension}
"""

rejected_schema_change_sql = """
{{ config(materialized="incremental", unique_key="id", on_schema_change="fail") }}
select id{% if is_incremental() %}, id * 10 as extra{% endif %} from {{ ref("m_1") }}
"""

raising_python = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key="id")
    if dbt.is_incremental:
        raise RuntimeError("the model itself failed")
    return dbt.ref("m_1")
"""


class TestPythonIncrementalStagingAfterFailedRun:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "m_1.sql": m_1,
            "rejected_sql.sql": rejected_schema_change_sql,
            "rejected_pandas.py": rejected_schema_change_python_template.format(
                extension=".df()"
            ),
            "rejected_relation.py": rejected_schema_change_python_template.format(extension=""),
            "raising.py": raising_python,
        }

    @pytest.mark.parametrize(
        "model,error",
        [
            # a SQL model stages in a temporary table
            ("rejected_sql", "out of sync"),
            ("rejected_pandas", "out of sync"),
            ("rejected_relation", "out of sync"),
            # the staging table is never written
            ("raising", "the model itself failed"),
        ],
    )
    def test_failed_run_leaves_no_staging_table(self, project, model, error):
        run_dbt(["run", "-s", "m_1", model])
        results = run_dbt(["run", "-s", model], expect_pass=False)
        assert error in results[0].message
        assert staging_tables(project, model) == []


fail_after_main_macro = """
{% macro fail_after_main() %}
  {% if execute and var("fail_after_main", false) %}
    {{ exceptions.raise_compiler_error("the post-hook failed") }}
  {% endif %}
{% endmacro %}
"""

append_python_template = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key="id")
    return dbt.ref("m_1"){extension}
"""


@pytest.mark.skip_profile("md", reason="The md profile disables transactions")
class TestPythonIncrementalStagingAfterFailedPostHook:
    """A post-hook that fails without a database error leaves the transaction open."""

    pandas_model = "hook_pandas"
    relation_model = "hook_relation"

    @pytest.fixture(scope="class")
    @classmethod
    def macros(cls):
        return {"fail_after_main.sql": fail_after_main_macro}

    @pytest.fixture(scope="class")
    @classmethod
    def project_config_update(cls):
        return {"models": {"+post-hook": "{{ fail_after_main() }}"}}

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "m_1.sql": m_1,
            f"{cls.pandas_model}.py": append_python_template.format(extension=".df()"),
            f"{cls.relation_model}.py": append_python_template.format(extension=""),
        }

    def test_failed_post_hook_leaves_no_staging_table(self, project):
        models = [self.pandas_model, self.relation_model]
        run_dbt(["run"])
        m_1_relation = project.adapter.Relation.create(
            database=project.database, schema=project.test_schema, identifier="m_1"
        )
        project.run_sql(f"insert into {m_1_relation}(id) values (6)")

        results = run_dbt(
            ["run", "-s", *models, "--vars", "fail_after_main: true"], expect_pass=False
        )

        assert len(results) == 2
        for result in results:
            assert "the post-hook failed" in result.message
        for model in models:
            assert staging_tables(project, model) == []
            # the new row was rolled back with the failed run
            assert row_count(project, model) == 5


class TestPythonIncrementalRemoteStagingAfterFailedPostHook(
    TestPythonIncrementalStagingAfterFailedPostHook
):
    pandas_model = "remote_hook_pandas"
    relation_model = "remote_hook_relation"

    @pytest.fixture(scope="class")
    @classmethod
    def dbt_profile_target(cls, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            **target.get("capabilities", {}),
            "uses_remote_temp_schema": True,
        }
        return target


microbatch_events_sql = """
{{ config(materialized="table", event_time="ts") }}
select 1 as id, timestamp '2020-01-01 12:00:00' as ts
union all
select 2 as id, timestamp '2020-01-02 12:00:00' as ts
"""

rejected_batch_python = """
def model(dbt, session):
    dbt.config(
        materialized="incremental",
        incremental_strategy="microbatch",
        event_time="ts",
        batch_size="day",
        begin="2020-01-01",
        on_schema_change="fail",
    )
    df = dbt.ref("microbatch_events")
    if dbt.is_incremental:
        df = df.project("id, ts, id * 10 as extra")
    return df
"""


class TestPythonMicrobatchStagingAfterFailedBatch:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "microbatch_events.sql": microbatch_events_sql,
            "rejected_batch.py": rejected_batch_python,
        }

    def test_failed_batch_leaves_no_staging_table(self, project):
        # the first batch creates the table and the second one is rejected
        results = run_dbt(
            ["run", "--event-time-start", "2020-01-01", "--event-time-end", "2020-01-03"],
            expect_pass=False,
        )

        batch_results = results[-1].batch_results
        assert len(batch_results.successful) == 1
        assert len(batch_results.failed) == 1
        assert staging_tables(project, "rejected_batch") == []


@pytest.mark.skip_profile("md", reason="Remote staging is also dropped by the model hooks")
class TestPythonIncrementalDropsStagingTableOnce:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "m_1.sql": m_1,
            "dropped_once.py": append_python_template.format(extension=".df()"),
        }

    def test_successful_run_drops_the_staging_table_once(self, project, monkeypatch):
        statements = []
        add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            statements.append(sql)
            return add_query(self, sql, *args, **kwargs)

        run_dbt(["run"])
        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)
        run_dbt(["run", "-s", "dropped_once"])

        drops = [
            sql for sql in statements if "drop table if exists" in sql and "dropped_once__" in sql
        ]
        assert len(drops) == 1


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


quoted_alias_python_model = """
def model(dbt, con):
    dbt.config(materialized="{materialized}", alias="{alias}")
    return con.query("select 1 as id")
"""


class TestPythonModelAliasNeedsQuoting:
    """An alias that is not a bare identifier is quoted for the model's own table and
    must be quoted for the dataframe it is created from, too."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "apostrophe_table.py": quoted_alias_python_model.format(
                materialized="table", alias="team's orders"
            ),
            "spaced_table.py": quoted_alias_python_model.format(
                materialized="table", alias="python table-alias"
            ),
            "spaced_incremental.py": quoted_alias_python_model.format(
                materialized="incremental", alias="python incremental-alias"
            ),
        }

    def test_run(self, project):
        # the second run builds the incremental model from a staging table
        run_dbt(["run"])
        run_dbt(["run"])
        assert row_count(project, "team's orders") == 1
        assert row_count(project, "python table-alias") == 1
        assert row_count(project, "python incremental-alias") == 2
