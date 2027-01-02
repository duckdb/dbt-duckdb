import duckdb
import pytest
from packaging.version import Version

from dbt.tests.adapter.persist_docs.test_persist_docs import (
    BasePersistDocs,
    BasePersistDocsColumnMissing,
    BasePersistDocsCommentOnQuotedColumn,
)
from dbt.tests.util import run_dbt
# DuckLake support is merged and will be available in a future release:
# https://github.com/duckdb/ducklake/pull/1102


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake does not support comments on view columns"
)
class TestPersistDocs(BasePersistDocs):
    pass


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake does not support comments on view columns"
)
class TestPersistDocsColumnMissing(BasePersistDocsColumnMissing):
    pass


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake does not support comments on view columns"
)
class TestPersistDocsCommentOnQuotedColumn(BasePersistDocsCommentOnQuotedColumn):
    pass


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("1.5.0"),
    reason="Case-insensitive COMMENT ON COLUMN for views requires DuckDB >= 1.5.0",
)
@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake does not support comments on view columns"
)
class TestPersistDocsUnquotedColumnCase:
    @pytest.fixture(scope="class")
    def models(self):
        return {"mixed_case_model.sql": "select 1 as CustomerID"}

    @pytest.fixture(scope="class")
    def properties(self):
        return {
            "schema.yml": """
version: 2
models:
  - name: mixed_case_model
    columns:
      - name: customerid
        description: customer key
"""
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"models": {"test": {"+persist_docs": {"columns": True}}}}

    def test_unquoted_column_comment_ignores_case(self, project):
        run_dbt()
        catalog = run_dbt(["docs", "generate"])
        node = catalog.nodes["model.test.mixed_case_model"]
        assert node.columns["CustomerID"].comment == "customer key"


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake does not support comments on view columns"
)
class TestPersistDocsColumnNameNeedsQuotes:
    @pytest.fixture(scope="class")
    def models(self):
        return {"spaces_model.sql": 'select 1 as "Order Date", 2 as "1st"'}

    @pytest.fixture(scope="class")
    def properties(self):
        return {
            "schema.yml": """
version: 2
models:
  - name: spaces_model
    columns:
      - name: order date
        description: when it was ordered
      - name: 1st
        description: the first one
"""
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"models": {"test": {"+persist_docs": {"columns": True}}}}

    def test_column_names_are_quoted(self, project):
        run_dbt()
        catalog = run_dbt(["docs", "generate"])
        columns = catalog.nodes["model.test.spaces_model"].columns
        assert columns["Order Date"].comment == "when it was ordered"
        assert columns["1st"].comment == "the first one"
