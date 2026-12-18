import ast
import re
from pathlib import Path

import duckdb
import pytest
from dbt.tests.util import run_dbt
from packaging.version import Version


models__table_properties = """
{{ config(materialized='view', table_properties="with (type = 'iceberg', location = 's3://bucket/table')") }}

{{ render_create_table_as() }}
"""

models__native_partitioned = """
{{ config(materialized='view', partitioned_by=['ds', 'region']) }}

{{ render_create_table_as() }}
"""

models__table_properties_and_partitioned = """
{{ config(materialized='view', partitioned_by='ds', table_properties="with (type = 'iceberg')") }}

{{ render_create_table_as() }}
"""

models__plain = """
{{ config(materialized='view') }}

{{ render_create_table_as() }}
"""

models__temporary = """
{{ config(materialized='view', partitioned_by='ds', table_properties="with (type = 'iceberg')") }}

{{ render_create_table_as(temporary=true) }}
"""

models__native_partitioned_python = """
{{ config(materialized='view', partitioned_by='ds') }}

{{ render_py_write_table() }}
"""

models__python_quoted_options = """
{{ config(materialized='view', table_properties="with (type = 'iceberg',\\n location = 's3://bucket/table')") }}

{{ render_py_write_table() }}
"""

models__staging_opt_out = """
{{ config(materialized='view', partitioned_by='ds', table_properties="with (type = 'iceberg')") }}

{{ render_create_table_as(table_options='') }}
"""

models__dict_properties = """
{{ config(materialized='view', table_properties={'type': 'iceberg'}) }}

{{ render_create_table_as() }}
"""

models__contract_native_partitioned = """
{{ config(materialized='view', partitioned_by='ds', contract={'enforced': True}) }}

{{ render_create_table_as("select 1 as ds, 'a' as value") }}
"""

models__render_options = """
{{ config(materialized='view', partitioned_by=['ds', 'region']) }}

{{ duckdb__get_create_table_options(this, false, duckdb__get_partitioned_by(this, false)) }}
"""

schema_yml = """
version: 2

models:
  - name: contract_native_partitioned
    columns:
      - name: ds
        data_type: integer
      - name: value
        data_type: string
"""

macros__render_create_table_as = """
{% macro render_create_table_as(compiled_code='select 1 as ds, 2 as region', temporary=false, language='sql', table_options=none) %}
  {%- set partitioned_by = duckdb__get_partitioned_by(this, temporary) -%}
  {{ return(duckdb__create_table_as(temporary, this, compiled_code, language, partitioned_by=partitioned_by, table_options=table_options)) }}
{% endmacro %}
"""

macros__render_py_write_table = """
{% macro render_py_write_table(compiled_code='def model(dbt, session):\\n    return None', temporary=false) %}
  {%- set partitioned_by = duckdb__get_partitioned_by(this, temporary) -%}
  {{ return(py_write_table(temporary, this, compiled_code, partitioned_by=partitioned_by)) }}
{% endmacro %}
"""

macros__hook_override = """
{% macro duckdb__create_table_options(relation, temporary) %}
  {{ return("with (type = 'iceberg', location = 's3://bucket/override')") }}
{% endmacro %}
"""


def read_compiled_file(project, model_name, extension="sql"):
    compiled_root = Path(project.project_root) / "target" / "compiled"
    matches = list(compiled_root.rglob(f"{model_name}.{extension}"))
    assert matches, f"Compiled file not found for model '{model_name}.{extension}'"

    project_name = getattr(project, "project_name", None)
    if project_name:
        named_matches = [path for path in matches if project_name in path.parts]
        if named_matches:
            matches = named_matches

    assert len(matches) == 1, (
        f"Expected one compiled file for '{model_name}', found {len(matches)}"
    )
    return matches[0].read_text()


def normalize_sql(sql):
    return " ".join(sql.split())


class BaseCreateTableOptionsCompile:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        # Not "create_table_options": the package namespace would shadow the macro.
        return {
            "name": "table_options_tests",
            "macro-paths": ["macros"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "table_properties.sql": models__table_properties,
            "native_partitioned.sql": models__native_partitioned,
            "table_properties_and_partitioned.sql": models__table_properties_and_partitioned,
            "plain.sql": models__plain,
            "temporary.sql": models__temporary,
            "native_partitioned_python.sql": models__native_partitioned_python,
            "python_quoted_options.sql": models__python_quoted_options,
            "staging_opt_out.sql": models__staging_opt_out,
            "contract_native_partitioned.sql": models__contract_native_partitioned,
            "render_options.sql": models__render_options,
            "schema.yml": schema_yml,
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {
            "render_create_table_as.sql": macros__render_create_table_as,
            "render_py_write_table.sql": macros__render_py_write_table,
        }


@pytest.mark.skip_database_type(
    "ducklake", reason="Native PARTITIONED BY rendering is validated on a non-DuckLake catalog"
)
class TestNativePartitionedByCompile(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target.pop("is_ducklake", None)
        target["capabilities"] = {"native_partitioned_by": True}
        return target

    def test_table_properties_renders_with_clause(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "table_properties"))
        assert "with (type = 'iceberg', location = 's3://bucket/table') as (" in sql

    def test_native_partitioned_by_renders_in_create_table(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "native_partitioned")).lower()
        assert re.search(r"create table .* partitioned by \(ds, region\) as \(", sql)
        assert "set partitioned by" not in sql
        assert "limit 0" not in sql

    def test_table_properties_and_native_partitioned_by_compose(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "table_properties_and_partitioned"))
        assert "partitioned by (ds) with (type = 'iceberg') as (" in sql
        # DuckDB's parser only accepts PARTITIONED BY (...) before WITH (...)
        if Version(duckdb.__version__) >= Version("1.5.0"):
            duckdb.connect().extract_statements(sql)

    def test_plain_model_sql_unchanged(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "plain"))
        assert re.search(
            r'create table "[^"]+"\."[^"]+"\."plain" as \( select 1 as ds, 2 as region \);',
            sql,
        )

    def test_temporary_table_gets_no_options(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "temporary")).lower()
        assert "create temporary table" in sql
        assert "partitioned by" not in sql
        assert "with (type" not in sql

    def test_native_partitioned_by_python_model(self, project):
        run_dbt(["compile"])
        python_code = normalize_sql(read_compiled_file(project, "native_partitioned_python"))
        assert "partitioned by (ds) as select * from" in python_code
        assert "set partitioned by" not in python_code

    def test_native_partitioned_by_contract_model(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "contract_native_partitioned")).lower()
        assert re.search(r"\) partitioned by \(ds\) ;", sql)
        assert "set partitioned by" not in sql

    def test_options_combiner_output(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "render_options"))
        assert sql == "partitioned by (ds, region)"

    def test_staging_opt_out_gets_no_options(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "staging_opt_out")).lower()
        assert "with (type" not in sql
        assert "partitioned by" not in sql
        assert "set partitioned by" not in sql

    def test_python_model_quoted_multiline_options(self, project):
        run_dbt(["compile"])
        python_code = read_compiled_file(project, "python_quoted_options")
        ast.parse(python_code)
        assert "s3://bucket/table" in python_code
        assert "\\n" in python_code


@pytest.mark.skip_database_type(
    "ducklake", reason="Native PARTITIONED BY rendering is validated on a non-DuckLake catalog"
)
class TestCreateTableOptionsHookOverride(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target.pop("is_ducklake", None)
        target["capabilities"] = {"native_partitioned_by": True}
        return target

    @pytest.fixture(scope="class")
    def macros(self):
        return {
            "render_create_table_as.sql": macros__render_create_table_as,
            "render_py_write_table.sql": macros__render_py_write_table,
            "hook_override.sql": macros__hook_override,
        }

    def test_hook_override_replaces_default(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "plain"))
        assert "with (type = 'iceberg', location = 's3://bucket/override') as (" in sql

    def test_native_partitioned_by_renders_before_hook_override(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "native_partitioned"))
        assert (
            "partitioned by (ds, region) "
            "with (type = 'iceberg', location = 's3://bucket/override') as (" in sql
        )
        if Version(duckdb.__version__) >= Version("1.5.0"):
            duckdb.connect().extract_statements(sql)

    def test_temporary_table_gets_no_hook_override_options(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "temporary")).lower()
        assert "create temporary table" in sql
        assert "override" not in sql
        assert "partitioned by" not in sql


@pytest.mark.skip_database_type(
    "ducklake", reason="This test validates behavior on a non-DuckLake database"
)
class TestNonNativePartitionedByCompile(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target.pop("capabilities", None)
        target.pop("is_ducklake", None)
        return target

    def test_partitioned_by_ignored_without_opt_in(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "native_partitioned")).lower()
        assert "partitioned by" not in sql

    def test_table_properties_still_renders_without_opt_in(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "table_properties"))
        assert "with (type = 'iceberg', location = 's3://bucket/table') as (" in sql


class TestDucklakeCreateTableOptionsCompile(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["is_ducklake"] = True
        return target

    def test_ducklake_partitioned_by_still_uses_alter(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "native_partitioned")).lower()
        assert re.search(r"alter table(.*)set partitioned by \(ds, region\)", sql)
        assert not re.search(r"create table .* partitioned by \(ds, region\) as \(", sql)

    def test_ducklake_table_properties_renders_in_create(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "table_properties_and_partitioned"))
        assert "with (type = 'iceberg') as (" in sql
        assert re.search(r"alter table(.*)set partitioned by \(ds\)", sql.lower())


class TestDucklakeWinsOverNativeOptIn(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["is_ducklake"] = True
        target["capabilities"] = {"native_partitioned_by": True}
        return target

    def test_ducklake_wins_over_native_opt_in(self, project):
        run_dbt(["compile"])
        sql = normalize_sql(read_compiled_file(project, "native_partitioned")).lower()
        assert re.search(r"alter table(.*)set partitioned by \(ds, region\)", sql)
        assert not re.search(r"create table .* partitioned by \(ds, region\) as \(", sql)


class TestNonStringTableProperties(BaseCreateTableOptionsCompile):
    @pytest.fixture(scope="class")
    def models(self):
        return {"dict_properties.sql": models__dict_properties}

    def test_dict_table_properties_is_a_compiler_error(self, project):
        with pytest.raises(Exception, match="table_properties must be a string"):
            run_dbt(["compile"])


seeds__seed_table_csv = """ds,region
2024-01-01,us
"""

seeds__schema_yml = """
version: 2

seeds:
  - name: seed_table
    config:
      table_properties: "/* seed-table-properties */"
"""


class TestCreateTableOptionsSeed:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "table_options_seed_tests",
            "macro-paths": ["macros"],
            "seed-paths": ["seeds"],
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "seed_table.csv": seeds__seed_table_csv,
            "schema.yml": seeds__schema_yml,
        }

    def test_seed_create_table_carries_table_properties(self, project):
        run_dbt(["seed"])
        run_files = list((Path(project.project_root) / "target" / "run").rglob("seed_table.csv"))
        assert run_files, "Seed run file not found"
        sql = normalize_sql(run_files[0].read_text())
        assert "/* seed-table-properties */" in sql
        assert re.search(r'create table "[^"]+"\."[^"]+"\."seed_table" \(.*\) /\*', sql)
