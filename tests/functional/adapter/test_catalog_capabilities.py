import pytest
from dbt.tests.util import run_dbt

macros__drop_relation_by_name = """
{% macro drop_relation_by_name(database, schema, identifier, type) %}
  {%- set relation = api.Relation.create(
      database=database, schema=schema, identifier=identifier, type=type) -%}
  {% do adapter.drop_relation(relation) %}
{% endmacro %}
"""

models__cap_table = """
{{ config(materialized='table') }}

select 1 as id, 'a' as value
"""

models__cap_incremental = """
{{ config(materialized='incremental', unique_key='id') }}

{% if is_incremental() %}
select 1 as id, 'b' as value
union all
select 2 as id, 'c' as value
{% else %}
select 1 as id, 'a' as value
{% endif %}
"""


def _drop_relation(project, identifier, type="table", expect_pass=True):
    database = project.adapter.config.credentials.database
    return run_dbt(
        [
            "run-operation",
            "drop_relation_by_name",
            "--args",
            f"{{database: {database}, schema: {project.test_schema}, identifier: {identifier}, type: {type}}}",
        ],
        expect_pass=expect_pass,
    )


def _relation_count(project, catalog_view, name_column, identifier):
    database = project.adapter.config.credentials.database
    rows = project.run_sql(
        f"""
        select count(*) from {catalog_view}
        where database_name = '{database}'
          and schema_name = '{project.test_schema}'
          and {name_column} = '{identifier}'
        """,
        fetch="one",
    )
    return rows[0]


def _table_count(project, identifier):
    return _relation_count(project, "duckdb_tables()", "table_name", identifier)


def _drop_sql(project, identifier):
    """The DROP statement dbt executed for the relation, from DuckDB's query log."""
    rows = project.run_sql(
        f"""
        select message from duckdb_logs()
        where message ilike '%drop table%'
          and message ilike '%{project.test_schema}%'
          and message ilike '%{identifier}%'
        order by timestamp
        """,
        fetch="all",
    )
    assert rows, f"No DROP statement for {identifier} in DuckDB query log"
    return rows[-1][0].lower()


def _create_table(project):
    project.run_sql("call enable_logging()")
    project.run_sql(f"create schema if not exists {project.test_schema}")
    project.run_sql(f"create table {project.test_schema}.cap_t (id integer)")


class BaseCatalogCapabilities:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "catalog_capabilities",
            "macro-paths": ["macros"],
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {"drop_relation_by_name.sql": macros__drop_relation_by_name}


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake catalogs do not drop with cascade by default"
)
class TestDropRelationCascadeDefault(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        # Avoid mutating the session-scoped fixture in-place.
        target = dict(dbt_profile_target)
        target.pop("is_ducklake", None)
        return target

    def test_drop_uses_cascade(self, project):
        _create_table(project)

        _drop_relation(project, "cap_t")

        assert "cascade" in _drop_sql(project, "cap_t")
        assert _table_count(project, "cap_t") == 0


class TestDropRelationCascadeDisabled(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {"supports_drop_cascade": False}
        return target

    def test_drop_omits_cascade(self, project):
        _create_table(project)

        _drop_relation(project, "cap_t")

        assert "cascade" not in _drop_sql(project, "cap_t")
        assert _table_count(project, "cap_t") == 0


class TestRebuildDefaults(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "cap_table.sql": models__cap_table,
            "cap_incremental.sql": models__cap_incremental,
        }

    def test_table_and_incremental_rebuilds(self, project):
        run_dbt(["run"])
        run_dbt(["run"])
        run_dbt(["run", "--full-refresh", "--select", "cap_incremental"])

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]


class TestRebuildWithoutRenameOrTransactions(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_transactions": False,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "cap_table.sql": models__cap_table,
            "cap_incremental.sql": models__cap_incremental,
        }

    def test_table_and_incremental_rebuild_in_place(self, project):
        run_dbt(["run"])
        # Second run rebuilds both relations in place under their final names.
        run_dbt(["run"])
        run_dbt(["run", "--full-refresh", "--select", "cap_incremental"])

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_table order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]
        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]
