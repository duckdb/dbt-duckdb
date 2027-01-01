import os
import pytest
from dbt.tests.util import run_dbt, relation_from_name
from dbt.adapters.duckdb import DuckDBConnectionManager

upstream_model_sql = """
select range from range(3)
"""

upstream_partition_by_model = """
{{ config(materialized='external', options={"partition_by": "a"}) }}
select range as a, 'foo' as b from range(5)
"""

downstream_model_sql = """
select range * 2 from {{ ref('upstream_model') }}
"""

other_downstream_model_sql = """
select range * 5 from {{ ref('upstream_model') }}
"""

downstream_of_partition_model = """
select a from {{ ref('upstream_partition_by_model') }}
"""


# class must begin with 'Test'
class TestRematerializeDownstreamExternalModel:
    """
    External models should load in dependencies when they exist.

    We test that after materializing upstream and downstream models, we can
    materialize the downstream model by itself, even if we are using an
    in-memory database.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "rematerialize")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target
    
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
            "models": {"+materialized": "external"},
            "on-run-start": ["{{ register_upstream_external_models() }}"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_model.sql": upstream_model_sql,
            "upstream_partition_by_model.sql": upstream_partition_by_model,
            "downstream_model.sql": downstream_model_sql,
            "other_downstream_model.sql": other_downstream_model_sql,
            "downstream_of_partition_model.sql": downstream_of_partition_model,
        }

    def test_run(self, project):
        run_dbt(["run"])

        # Force close the :memory: connection
        DuckDBConnectionManager.close_all_connections()
        run_dbt(
            [
                "run",
                "--select",
                "downstream_model other_downstream_model downstream_of_partition_model",
            ]
        )

        # really makes sure we have created the downstream model
        relation = relation_from_name(project.adapter, "downstream_of_partition_model")
        result = project.run_sql(f"select count(*) as num_rows from {relation}", fetch="one")
        assert result[0] == 5


ephemeral_model = """
{{ config(materialized='ephemeral') }}
select range from {{ ref('upstream_model') }}
"""

nested_ephemeral_model = """
{{ config(materialized='ephemeral') }}
select range + 1 as range from {{ ref('ephemeral_model') }}
"""

downstream_of_ephemeral_model = """
select range from {{ ref('ephemeral_model') }}
"""

downstream_of_nested_ephemeral_model = """
select range from {{ ref('nested_ephemeral_model') }}
"""


class TestRematerializeThroughEphemeralModel:
    """
    An ephemeral model is inlined into the models that use it, so the external
    models it reads must be registered when only its downstream models run.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        dbt_profile_target["external_root"] = str(tmp_path_factory.mktemp("ephemeral"))
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
            "models": {"+materialized": "external"},
            "on-run-start": ["{{ register_upstream_external_models() }}"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_model.sql": upstream_model_sql,
            "ephemeral_model.sql": ephemeral_model,
            "nested_ephemeral_model.sql": nested_ephemeral_model,
            "downstream_of_ephemeral_model.sql": downstream_of_ephemeral_model,
            "downstream_of_nested_ephemeral_model.sql": downstream_of_nested_ephemeral_model,
        }

    @pytest.mark.parametrize(
        "model, expected",
        [
            ("downstream_of_ephemeral_model", [0, 1, 2]),
            ("downstream_of_nested_ephemeral_model", [1, 2, 3]),
        ],
    )
    def test_run_downstream_only(self, project, model, expected):
        run_dbt(["run"])

        # drop the upstream view, as a new :memory: connection does
        upstream = relation_from_name(project.adapter, "upstream_model")
        project.run_sql(f"drop view {upstream}")
        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", model])

        relation = relation_from_name(project.adapter, model)
        rows = project.run_sql(f"select range from {relation} order by range", fetch="all")
        assert [row[0] for row in rows] == expected


upstream_csv_gzip_model = """
{{ config(materialized='external', format='csv', options={'compression': 'gzip'}) }}
select range as id, 'name_' || range as name from range(3)
"""

upstream_csv_no_header_model = """
{{ config(
    materialized='external',
    format='csv',
    options={'header': 'false'},
    csv_read_options={'header': 'false', 'auto_detect': 'true'},
) }}
select 'a' || range as a, 'b' || range as b from range(3)
"""

upstream_txt_location_model = """
{{ config(
    materialized='external',
    format='csv',
    location="{{ adapter.external_root() }}/upstream_txt_location.txt",
) }}
select range as id from range(4)
"""

downstream_of_csv_gzip_model = """
select id, name from {{ ref('upstream_csv_gzip_model') }}
"""

downstream_of_csv_no_header_model = """
select * from {{ ref('upstream_csv_no_header_model') }}
"""

downstream_of_txt_location_model = """
select id from {{ ref('upstream_txt_location_model') }}
"""


class TestRematerializeDownstreamExternalReadOptions:
    """
    The upstream views that register_upstream_external_models creates must read
    the external files the same way the external materialization does: with the
    write compression, the configured read options and a rendered location.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "rematerialize_read_options")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
            "models": {"+materialized": "external"},
            "on-run-start": ["{{ register_upstream_external_models() }}"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_csv_gzip_model.sql": upstream_csv_gzip_model,
            "upstream_csv_no_header_model.sql": upstream_csv_no_header_model,
            "upstream_txt_location_model.sql": upstream_txt_location_model,
            "downstream_of_csv_gzip_model.sql": downstream_of_csv_gzip_model,
            "downstream_of_csv_no_header_model.sql": downstream_of_csv_no_header_model,
            "downstream_of_txt_location_model.sql": downstream_of_txt_location_model,
        }

    def test_run(self, project):
        run_dbt(["run"])

        # Force close the :memory: connection so the upstream views are gone
        DuckDBConnectionManager.close_all_connections()
        run_dbt(
            [
                "run",
                "--select",
                "downstream_of_csv_gzip_model downstream_of_csv_no_header_model"
                " downstream_of_txt_location_model",
            ]
        )

        expected = {
            "downstream_of_csv_gzip_model": 3,
            "downstream_of_csv_no_header_model": 3,
            "downstream_of_txt_location_model": 4,
        }
        for name, num_rows in expected.items():
            relation = relation_from_name(project.adapter, name)
            result = project.run_sql(f"select count(*) from {relation}", fetch="one")
            assert result[0] == num_rows, name

        # the headerless file is read back without treating its first row as a header
        relation = relation_from_name(project.adapter, "downstream_of_csv_no_header_model")
        result = project.run_sql(f"select min(column0) from {relation}", fetch="one")
        assert result[0] == "a0"


def count_rows_of(upstream_model):
    return f"select count(*) as num_rows from {{{{ ref('{upstream_model}') }}}}"


def rows_seen_downstream(project, upstream_models):
    """The number of rows each downstream model counted in its upstream model."""
    seen = {}
    for name in upstream_models:
        relation = relation_from_name(project.adapter, f"downstream_of_{name}")
        seen[name] = project.run_sql(f"select num_rows from {relation}", fetch="one")[0]
    return seen


# An external model that returns no rows is written with a sentinel row of NULLs
# in these outputs, and its own view hides that row
empty_upstream_models = {
    "empty_csv_model": "{{ config(materialized='external', format='csv') }}",
    "empty_json_model": "{{ config(materialized='external', format='json') }}",
    "empty_partition_by_model": (
        "{{ config(materialized='external', options={'partition_by': 'id'}) }}"
    ),
    "empty_per_thread_output_model": (
        "{{ config(materialized='external', options={'per_thread_output': true}) }}"
    ),
}

empty_upstream_select_sql = """
select 1 as id, 'a' as name where false
"""

empty_upstream_schema_yml = """
version: 2
models:
  - name: empty_csv_model
    columns:
      - name: name
        tests:
          - not_null
  - name: empty_json_model
    columns:
      - name: name
        tests:
          - not_null
  - name: empty_partition_by_model
    columns:
      - name: name
        tests:
          - not_null
  - name: empty_per_thread_output_model
    columns:
      - name: name
        tests:
          - not_null
"""


class TestRematerializeDownstreamEmptyExternalModels:
    """
    The upstream views that register_upstream_external_models creates must hide
    the sentinel row of an external model that returned no rows, as the model's
    own view does, so a command that does not build the model sees no rows in it.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "rematerialize_empty")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
            "models": {"+materialized": "external"},
            "on-run-start": ["{{ register_upstream_external_models() }}"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        models = {"schema.yml": empty_upstream_schema_yml}
        for name, config in empty_upstream_models.items():
            models[f"{name}.sql"] = config + empty_upstream_select_sql
            models[f"downstream_of_{name}.sql"] = count_rows_of(name)
        return models

    @pytest.fixture(scope="class")
    def rows_seen_in_build(self, project):
        # the not_null tests run right after the models they test, and pass
        run_dbt(["build"])
        return rows_seen_downstream(project, empty_upstream_models)

    def test_downstream_only_run(self, project, rows_seen_in_build):
        expected = {name: 0 for name in empty_upstream_models}
        assert rows_seen_in_build == expected

        # Force close the :memory: connection so the upstream views are gone
        DuckDBConnectionManager.close_all_connections()
        run_dbt(
            [
                "run",
                "--select",
                " ".join(f"downstream_of_{name}" for name in empty_upstream_models),
            ]
        )
        assert rows_seen_downstream(project, empty_upstream_models) == expected

    def test_tests_in_a_later_command(self, project, rows_seen_in_build):
        # the same not_null tests, on models that are only registered this time
        DuckDBConnectionManager.close_all_connections()
        results = run_dbt(["test"])
        assert sum(r.status == "pass" for r in results) == len(empty_upstream_models)


# The file of a CSV model that really returns one row of NULLs is the same as the
# file of an empty model, so the hook cannot tell them apart
null_row_upstream_models = {
    "csv_single_null_row_model": """
{{ config(materialized='external', format='csv') }}
select null::integer as id, null::varchar as name
""",
    "csv_partly_null_row_model": """
{{ config(materialized='external', format='csv') }}
select 1 as id, null::varchar as name
""",
    "csv_null_row_and_data_row_model": """
{{ config(materialized='external', format='csv') }}
select null::integer as id, null::varchar as name
union all select 1, 'a'
""",
    "csv_quoted_column_name_model": """
{{ config(materialized='external', format='csv') }}
select 1 as "a ""quoted"" id", null::varchar as name
""",
    "csv_empty_quoted_column_name_model": """
{{ config(materialized='external', format='csv') }}
select 1 as "a ""quoted"" id", 'a' as name where false
""",
    "parquet_single_null_row_model": """
{{ config(materialized='external') }}
select null::integer as id, null::varchar as name
""",
    # with per_thread_output off the file is plain Parquet as well
    "parquet_per_thread_output_off_null_row_model": """
{{ config(materialized='external', options={'per_thread_output': false}) }}
select null::integer as id, null::varchar as name
""",
}


class TestRematerializeDownstreamExternalNullRows:
    """
    register_upstream_external_models hides the sentinel row of an empty model
    and no other row. The one exception is documented in the README under
    "Re-running external models with an in-memory version of dbt-duckdb": a model
    whose only row is all NULLs, in an output that can hold a sentinel row, reads
    as empty in a command that does not build it.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "rematerialize_null_rows")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
            "models": {"+materialized": "external"},
            "on-run-start": ["{{ register_upstream_external_models() }}"],
        }

    @pytest.fixture(scope="class")
    def models(self):
        models = {}
        for name, sql in null_row_upstream_models.items():
            models[f"{name}.sql"] = sql
            models[f"downstream_of_{name}.sql"] = count_rows_of(name)
        return models

    def test_run(self, project):
        expected = {
            "csv_single_null_row_model": 1,
            "csv_partly_null_row_model": 1,
            "csv_null_row_and_data_row_model": 2,
            "csv_quoted_column_name_model": 1,
            # an empty model: the filter itself quotes the column name
            "csv_empty_quoted_column_name_model": 0,
            "parquet_single_null_row_model": 1,
            "parquet_per_thread_output_off_null_row_model": 1,
        }
        run_dbt(["run"])
        assert rows_seen_downstream(project, null_row_upstream_models) == expected

        # Force close the :memory: connection so the upstream views are gone
        DuckDBConnectionManager.close_all_connections()
        run_dbt(
            [
                "run",
                "--select",
                " ".join(f"downstream_of_{name}" for name in null_row_upstream_models),
            ]
        )
        # the documented exception: this file is the file of an empty model
        expected["csv_single_null_row_model"] = 0
        assert rows_seen_downstream(project, null_row_upstream_models) == expected


@pytest.mark.skip_profile(
    "md", reason="Attaches a second in-memory database through the local profile"
)
class TestRematerializeUpstreamsInTwoDatabases:
    """
    A DuckDB transaction can write to only one attached database, so upstream
    external models in different databases must be registered in separate ones.
    """

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        dbt_profile_target["external_root"] = str(tmp_path_factory.mktemp("two_databases"))
        dbt_profile_target["attach"] = [{"path": ":memory:", "alias": "other"}]
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream_main.sql": "{{ config(materialized='external') }} select 1 as id",
            "upstream_other.sql": (
                "{{ config(materialized='external', database='other') }} select 2 as id"
            ),
            "downstream.sql": (
                "select id from {{ ref('upstream_main') }} "
                "union all select id from {{ ref('upstream_other') }}"
            ),
        }

    def test_run(self, project):
        run_dbt(["run"])

        # Force close the :memory: connection
        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", "downstream"])

        relation = relation_from_name(project.adapter, "downstream")
        result = project.run_sql(f"select id from {relation} order by id", fetch="all")
        assert result == [(1,), (2,)]
