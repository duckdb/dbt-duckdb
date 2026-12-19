import pytest

from dbt.tests.util import run_dbt

models__quote_in_name_sql = """
{{ config(materialized="table", alias="rec'd_orders") }}
select 1 as id
"""

models__quote_in_schema_sql = """
{{ config(materialized="table", schema="o'brien") }}
select 1 as id
"""


@pytest.mark.skip_profile("md")
class TestCatalogWithQuotesInNames:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "quote_in_name.sql": models__quote_in_name_sql,
            "quote_in_schema.sql": models__quote_in_schema_sql,
        }

    def test_docs_generate(self, project):
        run_dbt(["run"])

        catalog = run_dbt(["docs", "generate"])
        assert not catalog.errors
        names = sorted(node.metadata.name for node in catalog.nodes.values())
        assert names == ["quote_in_schema", "rec'd_orders"]

        # with --select dbt asks for the catalog of these relations only
        catalog = run_dbt(["docs", "generate", "--select", "quote_in_name", "quote_in_schema"])
        assert not catalog.errors
        assert len(catalog.nodes) == 2
