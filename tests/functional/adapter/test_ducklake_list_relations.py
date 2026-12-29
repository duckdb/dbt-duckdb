from pathlib import Path

import pytest
from dbt.tests.util import run_dbt

from tests.ducklake import BaseDucklakeIntegration


@pytest.fixture(scope="class")
def models__lake_table(test_database_name):
    return f"""
{{{{ config(materialized='table', database='{test_database_name}') }}}}
select 1 as id
"""


@pytest.fixture(scope="class")
def models__lake_view(test_database_name):
    return f"""
{{{{ config(materialized='view', database='{test_database_name}') }}}}
select id from {{{{ ref('lake_table') }}}}
"""


class TestDucklakeListRelations(BaseDucklakeIntegration):
    """Validate list_relations_without_caching on DuckLake catalogs (issue #857)."""

    @pytest.fixture(scope="class")
    def models(self, models__lake_table, models__lake_view):
        return {
            "lake_table.sql": models__lake_table,
            "lake_view.sql": models__lake_view,
        }

    def test_lists_live_tables_and_views_for_target_schema_only(
        self, project, test_database_name, profile_type
    ):
        result = run_dbt(["run"])
        target_schema = result.results[0].node.schema

        # Add a dropped table/view in the target schema and a table in an unrelated schema
        project.run_sql(
            f'create table "{test_database_name}"."{target_schema}".dropped_tbl (a int)'
        )
        project.run_sql(f'drop table "{test_database_name}"."{target_schema}".dropped_tbl')
        project.run_sql(
            f'create view "{test_database_name}"."{target_schema}".dropped_vw as select 1 as a'
        )
        project.run_sql(f'drop view "{test_database_name}"."{target_schema}".dropped_vw')

        other_schema = f"{target_schema}_other"
        project.run_sql(f'create schema if not exists "{test_database_name}"."{other_schema}"')
        project.run_sql(
            f'create table if not exists "{test_database_name}"."{other_schema}".other_tbl (a int)'
        )

        schema_rel = project.adapter.Relation.create(
            database=test_database_name,
            schema=target_schema,
        )
        if profile_type != "md":
            assert (
                project.adapter.catalog_capabilities(schema_rel).ducklake_metadata_prefix
                == f'"__ducklake_metadata_{test_database_name}"'
            )

        with project.adapter.connection_named("list_ducklake"):
            relations = project.adapter.list_relations_without_caching(schema_rel)

        listed = {(r.database, r.schema, r.identifier, r.type) for r in relations}
        assert listed == {
            (test_database_name, target_schema, "lake_table", "table"),
            (test_database_name, target_schema, "lake_view", "view"),
        }

        # Re-running dbt uses the relation cache populated by list_relations_without_caching
        results = run_dbt(["run"])
        assert len(results) == 2

    def test_case_insensitive_schema_lookup_and_uncommitted_tx_visibility(
        self, project, test_database_name, profile_type
    ):
        if profile_type == "md":
            pytest.skip("transaction-local DuckLake listing test is local-only")

        result = run_dbt(["run"])
        target_schema = result.results[0].node.schema

        # Schema lookup is case-insensitive and preserves stored schema case
        upper_schema_rel = project.adapter.Relation.create(
            database=test_database_name,
            schema=target_schema.upper(),
        )
        with project.adapter.connection_named("list_ducklake_upper"):
            relations = project.adapter.list_relations_without_caching(upper_schema_rel)
        assert {(r.identifier, r.schema, r.type) for r in relations} == {
            ("lake_table", target_schema, "table"),
            ("lake_view", target_schema, "view"),
        }

        # Inside an open transaction, uncommitted tables are still visible
        schema_rel = project.adapter.Relation.create(
            database=test_database_name,
            schema=target_schema,
        )
        with project.adapter.connection_named("list_ducklake_tx"):
            project.adapter.connections.begin()
            try:
                project.adapter.execute(
                    f'create table "{test_database_name}"."{target_schema}".in_tx_tbl (a int)',
                    auto_begin=False,
                )
                assert (
                    project.adapter.catalog_capabilities(schema_rel).ducklake_metadata_prefix
                    is None
                )
                relations = project.adapter.list_relations_without_caching(schema_rel)
                names = {r.identifier for r in relations}
                assert "in_tx_tbl" in names
            finally:
                project.adapter.connections.rollback_if_open()


@pytest.mark.requires_ducklake
@pytest.mark.skip_profile(
    "md",
    reason="Attaches a local DuckLake catalog using a custom profile without MotherDuck credentials",
)
class TestDucklakeCustomMetadataCatalogListing:
    """Validate listing when DuckLake uses custom METADATA_CATALOG / METADATA_SCHEMA."""

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, tmp_path_factory):
        root = Path(tmp_path_factory.mktemp("ducklake_custom_meta"))
        metadata_path = root / "metadata.ducklake"
        data_path = root / "data"
        data_path.mkdir(parents=True, exist_ok=True)
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "threads": 1,
                        "attach": [
                            {
                                "path": f"ducklake:{metadata_path}",
                                "alias": "custom_lake",
                                "options": {
                                    "data_path": str(data_path),
                                    "metadata_catalog": "my_meta_cat",
                                    "metadata_schema": "my_meta_sch",
                                },
                            }
                        ],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "m1.sql": "{{ config(materialized='table', database='custom_lake') }}\nselect 1 as id\n",
            "v1.sql": "{{ config(materialized='view', database='custom_lake') }}\nselect * from {{ ref('m1') }}\n",
        }

    def test_custom_metadata_catalog_and_schema(self, project):
        result = run_dbt(["run"])
        target_schema = result.results[0].node.schema
        schema_rel = project.adapter.Relation.create(
            database="custom_lake",
            schema=target_schema,
        )
        assert (
            project.adapter.catalog_capabilities(schema_rel).ducklake_metadata_prefix
            == '"my_meta_cat"."my_meta_sch"'
        )
        with project.adapter.connection_named("list_custom_meta"):
            relations = project.adapter.list_relations_without_caching(schema_rel)
        assert {(r.identifier, r.type) for r in relations} == {
            ("m1", "table"),
            ("v1", "view"),
        }
