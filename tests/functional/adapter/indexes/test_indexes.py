import json
import pytest
import re
from dbt.tests.util import (
    run_dbt,
    run_dbt_and_capture,
)
from tests.functional.adapter.indexes.fixtures import (
    models__incremental_sql,
    models__table_sql,
    seeds__seed_csv,
    snapshots__colors_sql,
)


INDEX_DEFINITION_PATTERN = re.compile(r"\((.*?)\)")


@pytest.mark.skip_database_type("ducklake", reason="DuckLake does not support indexes")
class TestIndex:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "table.sql": models__table_sql,
            "incremental.sql": models__incremental_sql,
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"seed.csv": seeds__seed_csv}

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {"colors.sql": snapshots__colors_sql}

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "config-version": 2,
            "seeds": {
                "quote_columns": False,
                "indexes": [
                    {"columns": ["country_code"], "unique": False},
                    {"columns": ["country_code", "country_name"], "unique": True},
                ],
            },
            "vars": {
                "version": 1,
            },
        }

    def test_table(self, project, unique_schema):
        for _ in range(2):
            results = run_dbt(["run", "--models", "table"])
            assert len(results) == 1

            indexes = self.get_indexes("table", project, unique_schema)
            expected = [
                {"columns": "column_a", "unique": False},
                {"columns": "column_b", "unique": False},
                {"columns": "column_a, column_b", "unique": False},
                {"columns": "column_b, column_a", "unique": True},
                {"columns": "column_a", "unique": False},
            ]
            assert len(indexes) == len(expected)

    def test_incremental(self, project, unique_schema):
        for additional_argument in [[], [], ["--full-refresh"]]:
            results = run_dbt(["run", "--models", "incremental"] + additional_argument)
            assert len(results) == 1

            indexes = self.get_indexes("incremental", project, unique_schema)
            expected = [
                {"columns": "column_a", "unique": False},
                {"columns": "column_a, column_b", "unique": True},
            ]
            assert len(indexes) == len(expected)

            # Regression for #660: full-refresh must clean up the __dbt_backup table.
            backup_tables = project.run_sql(
                f"""
                SELECT table_name
                FROM information_schema.tables
                WHERE lower(table_schema) = lower('{unique_schema}')
                  AND table_name LIKE '%__dbt_backup'
                """,
                fetch="all",
            )
            assert backup_tables == [], (
                f"__dbt_backup tables leaked after run: {backup_tables}"
            )

    def test_seed(self, project, unique_schema):
        for additional_argument in [[], [], ["--full-refresh"]]:
            results = run_dbt(["seed"] + additional_argument)
            assert len(results) == 1

            indexes = self.get_indexes("seed", project, unique_schema)
            expected = [
                {"columns": "country_code", "unique": False},
                {
                    "columns": "country_code, country_name",
                    "unique": True,
                },
            ]
            assert len(indexes) == len(expected)

    def test_snapshot(self, project, unique_schema):
        for version in [1, 2]:
            results = run_dbt(["snapshot", "--vars", f"version: {version}"])
            assert len(results) == 1

            indexes = self.get_indexes("colors", project, unique_schema)
            expected = [
                {"columns": "id", "unique": False},
                {"columns": "id, color", "unique": True},
            ]
            assert len(indexes) == len(expected)

    def get_indexes(self, table_name, project, unique_schema):
        sql = f"""
            SELECT
              sql as index_definition, is_unique
            FROM duckdb_indexes()
            WHERE
              schema_name = '{unique_schema}'
              AND 
              table_name = '{table_name}'
        """
        results = project.run_sql(sql, fetch="all")
        return [self.parse_index_definition(row[0], row[1]) for row in results]

    def parse_index_definition(self, index_definition, is_unique):
        index_definition = index_definition.lower()
        m = INDEX_DEFINITION_PATTERN.search(index_definition)
        return {
            "columns": m.group(1),
            "unique": is_unique,
        }


models__quote_in_name_sql = """
{{
  config(
    materialized = "table",
    alias = "rec'd_orders",
    indexes = [{'columns': ['id']}],
  )
}}

select 1 as id
"""


@pytest.mark.skip_database_type("ducklake", reason="DuckLake does not support indexes")
class TestIndexOnTableWithQuoteInName:
    @pytest.fixture(scope="class")
    def models(self):
        return {"quote_in_name.sql": models__quote_in_name_sql}

    def test_rebuild_keeps_index(self, project, unique_schema):
        # the second run drops the indexes of the existing table first
        for _ in range(2):
            results = run_dbt(["run"])
            assert len(results) == 1

        sql = f"""
            select count(*)
            from duckdb_indexes()
            where schema_name = '{unique_schema}'
              and table_name = 'rec''d_orders'
        """
        assert project.run_sql(sql, fetch="one")[0] == 1


models__replaced_sql = """
{{
  config(
    materialized = var("materialized", "table"),
    indexes = [{'columns': ['id'], 'unique': var("unique", false)}] if var("indexed", true) else [],
    post_hook = var("post_hook", []),
  )
}}

select 1 as id
"""


@pytest.mark.skip_database_type("ducklake", reason="DuckLake does not support indexes")
class TestIndexOnTableReplacedByView:
    """DuckDB does not rename a table that has an index, so a model that stops being
    a table has to drop the indexes of the old table first."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"replaced.sql": models__replaced_sql}

    def run_model(self, *args, expect_pass=True, **model_vars):
        results = run_dbt(
            ["run", "--vars", json.dumps(model_vars), *args], expect_pass=expect_pass
        )
        assert len(results) == 1
        return results[0]

    def get_relations(self, project, unique_schema):
        sql = f"""
            select table_name, table_type
            from information_schema.tables
            where table_schema = '{unique_schema}'
        """
        return project.run_sql(sql, fetch="all")

    def get_unique_flags(self, project, unique_schema):
        """The is_unique flag of each index in the test schema"""
        sql = f"select is_unique from duckdb_indexes() where schema_name = '{unique_schema}'"
        return [row[0] for row in project.run_sql(sql, fetch="all")]

    @pytest.mark.parametrize(
        "old, new, unique, keep_indexes_config",
        [
            ("table", "view", False, False),
            ("table", "external", False, False),
            ("incremental", "view", False, False),
            ("incremental", "external", False, False),
            ("table", "view", True, False),
            ("table", "view", False, True),
        ],
    )
    def test_replace(self, project, unique_schema, old, new, unique, keep_indexes_config):
        self.run_model("--full-refresh", materialized=old, unique=unique)
        assert self.get_relations(project, unique_schema) == [("replaced", "BASE TABLE")]
        assert self.get_unique_flags(project, unique_schema) == [unique]

        for _ in range(2):
            self.run_model(materialized=new, unique=unique, indexed=keep_indexes_config)
            # also checks that no backup of the old table is left
            assert self.get_relations(project, unique_schema) == [("replaced", "VIEW")]
            assert self.get_unique_flags(project, unique_schema) == []

        # switching back creates the index again
        self.run_model("--full-refresh", materialized=old, unique=unique)
        assert self.get_relations(project, unique_schema) == [("replaced", "BASE TABLE")]
        assert self.get_unique_flags(project, unique_schema) == [unique]

    @pytest.mark.parametrize("new", ["view", "external"])
    def test_failed_replace_keeps_table_and_index(self, project, unique_schema, new):
        self.run_model("--full-refresh", materialized="table")

        # the post-hook runs in the model's transaction, after the index was dropped
        result = self.run_model(
            materialized=new, post_hook="select * from no_such_table", expect_pass=False
        )
        assert "no_such_table" in result.message

        assert self.get_relations(project, unique_schema) == [("replaced", "BASE TABLE")]
        assert self.get_unique_flags(project, unique_schema) == [False]
