import json
from pathlib import Path

import pytest

from dbt.tests.util import run_dbt

model_with_custom_schema_sql = """
{{ config(schema='sales_gold') }}
select 1 as id
"""

model_without_custom_schema_sql = """
select 1 as id
"""


def _compiled_schemas(project):
    """Schema each compiled model resolved to, from the manifest."""
    manifest_path = Path(str(project.project_root)) / "target" / "manifest.json"
    manifest = json.loads(manifest_path.read_text())
    return {
        node["name"]: node["schema"]
        for node in manifest["nodes"].values()
        if node["resource_type"] == "model"
    }


@pytest.mark.skip_profile("md", "buenavista", "nightly")
class TestPreserveCustomSchemaDefault:
    """Without the flag, dbt-duckdb keeps the standard
    {target.schema}_{custom_schema_name} naming (issue #754)."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "mart.sql": model_with_custom_schema_sql,
            "plain.sql": model_without_custom_schema_sql,
        }

    def test_default_prefixes_target_schema(self, project, unique_schema):
        run_dbt(["compile"])
        assert _compiled_schemas(project) == {
            "mart": f"{unique_schema}_sales_gold",
            "plain": unique_schema,
        }


@pytest.mark.skip_profile("md", "buenavista", "nightly")
class TestPreserveCustomSchemaEnabled:
    """With preserve_custom_schema: true in the profile, a model's configured
    custom schema is used unchanged, while models without one still resolve
    to target.schema (issue #754)."""

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "schema": unique_schema,
                        "preserve_custom_schema": True,
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "mart.sql": model_with_custom_schema_sql,
            "plain.sql": model_without_custom_schema_sql,
        }

    def test_custom_schema_used_unchanged(self, project, unique_schema):
        run_dbt(["compile"])
        assert _compiled_schemas(project) == {
            "mart": "sales_gold",
            "plain": unique_schema,
        }
