import pytest

from dbt.tests.adapter.caching.test_caching import (
    BaseCachingLowercaseModel,
    BaseCachingSelectedSchemaOnly,
    BaseCachingUppercaseModel,
    BaseNoPopulateCache,
)
from dbt.tests.util import run_dbt


class TestCachingLowerCaseModelDuckDB(BaseCachingLowercaseModel):
    pass


class TestCachingUppercaseModelDuckDB(BaseCachingUppercaseModel):
    pass


class TestCachingSelectedSchemaOnlyDuckDB(BaseCachingSelectedSchemaOnly):
    pass


class TestNoPopulateCacheDuckDB(BaseNoPopulateCache):
    pass


mixed_case_schema_model_sql = """
{{ config(materialized='table', schema='Staging') }}
select 1 as id
"""

mixed_case_database_model_sql = """
{{ config(materialized='table', database='Analytics') }}
select 1 as id
"""

incremental_model_sql = """
{{ config(materialized='incremental') }}
select 1 as id
"""


@pytest.mark.skip_profile(
    "md",
    reason="Attaches a local :memory: database using a custom profile without MotherDuck credentials",
)
class TestUnquotedMixedCaseRelations:
    """With quoting disabled, DuckDB keeps the case of the names dbt creates, so
    the relations found in the catalog on the next run must still match them."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "quoting": {"database": False, "schema": False, "identifier": False},
        }

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "schema": unique_schema,
                        "attach": [{"path": ":memory:", "alias": "Analytics"}],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "Orders.sql": mixed_case_schema_model_sql,
            "Customers.sql": mixed_case_database_model_sql,
        }

    def test_rerun_finds_existing_relations(self, project):
        run_dbt(["run"])
        # the second run sees the tables created by the first one in the catalog
        results = run_dbt(["run"])
        assert len(results) == 2


@pytest.mark.skip_profile(
    "md",
    reason="Overrides profiles_config_update with a custom local profile without MotherDuck credentials",
)
class TestUnquotedSchemaStoredInAnotherCase:
    """DuckDB resolves a schema name whatever its case, so a profile can spell an
    existing schema in another case than the one it is stored in. The relations the
    first run creates there must still be found by the second run."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "quoting": {"database": False, "schema": False, "identifier": False},
        }

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        # the project fixture has created the schema as `unique_schema`, in lower case
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "schema": unique_schema.upper(),
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {"plain.sql": "{{ config(materialized='table') }}\nselect 1 as id\n"}

    def test_rerun_finds_existing_relations(self, project, unique_schema):
        run_dbt(["run"])
        stored = project.run_sql(
            "select schema_name, table_name from duckdb_tables()"
            f" where table_name = 'plain' and lower(schema_name) = '{unique_schema}'",
            fetch="all",
        )
        assert [tuple(row) for row in stored] == [(unique_schema, "plain")]
        # the second run sees the table created by the first one in the catalog
        results = run_dbt(["run"])
        assert len(results) == 1


class TestUnquotedIdentifierStoredInAnotherCase:
    """An incremental model must find its existing table when the table is stored in
    another case than the model's name, in either direction."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "quoting": {"database": False, "schema": False, "identifier": False},
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {"Events.sql": incremental_model_sql, "orders.sql": incremental_model_sql}

    def test_incremental_models_find_existing_tables(self, project):
        project.run_sql("create table {schema}.events as select 0 as id")
        project.run_sql('create table {schema}."ORDERS" as select 0 as id')
        run_dbt(["run"])
        run_dbt(["run"])
        for table in ["events", '"ORDERS"']:
            [count] = project.run_sql(f"select count(*) from {{schema}}.{table}", fetch="one")
            assert count == 3
