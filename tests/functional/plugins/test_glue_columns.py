import pytest

from dbt.adapters.duckdb.plugins import glue
from dbt.tests.util import run_dbt

# Each model runs twice and the second run writes another partition. run_date is a
# DATE in the model, the type DuckDB also reads from the hive path.
partitioned_config = """
    {{{{ config(
        materialized='external',
        location='{location}',
        format='{format}',
        glue_register=true,
        partition_columns=[{{'Name': 'run_date', 'Type': 'date', 'Value': var('run_date')}}],
        options={{'partition_by': 'run_date', 'overwrite_or_ignore': true{options}}}{extra}
    ) }}}}
"""

unpartitioned_config = """
    {{{{ config(
        materialized='external',
        location='{location}',
        format='parquet',
        glue_register=true
    ) }}}}
"""

# sum() over integers is a HUGEINT in DuckDB and a DOUBLE in the Parquet file
gains_a_column_sql = """
    select 1 as event_id
    {%- if var('changed', false) %}, (select sum(x) from (values (1), (2)) t(x)) as total{% endif %}
    , '{{ var('run_date') }}'::date as run_date
"""

drops_a_column_sql = """
    select 1 as event_id
    {%- if not var('changed', false) %}, 'a' as name{% endif %}
    , '{{ var('run_date') }}'::date as run_date
"""

unchanged_sql = """
    select 1 as event_id, {'a': 1, 'b': 'x'} as attrs, '{{ var('run_date') }}'::date as run_date
"""

# store_relation with the arguments it had before it took column_list
store_relation_without_column_list = """
{% macro store_relation(plugin, relation, location, format, config, wrote_sentinel=false) -%}
  {%- set column_list = adapter.get_columns_in_relation(relation) -%}
  {% do adapter.store_relation(plugin, relation, column_list, location, format, config, wrote_sentinel=wrote_sentinel) %}
{% endmacro %}
"""


def column_names(runs):
    return [list(columns) for columns in runs]


@pytest.mark.skip_profile("md")
class TestGlueColumnsAfterSchemaChange:
    """The columns registered in Glue are the columns of the model as it last ran."""

    @pytest.fixture(scope="class")
    def root(self, tmp_path_factory):
        return tmp_path_factory.mktemp("glue_columns")

    @pytest.fixture(scope="class")
    def models(self, root):
        def partitioned(name, options="", extra=""):
            return partitioned_config.format(
                location=root / name, format="parquet", options=options, extra=extra
            )

        union = ",\n        parquet_read_options={'union_by_name': True}"
        return {
            "events.sql": partitioned("events") + gains_a_column_sql,
            "events_dropped.sql": partitioned("events_dropped") + drops_a_column_sql,
            "events_unchanged.sql": partitioned("events_unchanged") + unchanged_sql,
            "events_return_files.sql": partitioned(
                "events_return_files", options=", 'RETURN_FILES': true"
            )
            + gains_a_column_sql,
            "events_return_stats.sql": partitioned(
                "events_return_stats", options=", 'return_stats': true"
            )
            + gains_a_column_sql,
            "events_union.sql": partitioned("events_union", extra=union) + gains_a_column_sql,
            "events_flat.sql": unpartitioned_config.format(location=root / "events_flat.parquet")
            + gains_a_column_sql,
        }

    @pytest.fixture(scope="class")
    def registered(self, project, class_mocker):
        """The columns of each table, name to type, as each of the two runs registered them."""
        client = class_mocker.Mock()
        client.get_table.return_value = None
        class_mocker.patch.object(glue, "_get_glue_client", return_value=client)

        run_dbt(["run", "--vars", "{run_date: '2018-01-01'}"])
        run_dbt(["run", "--vars", "{run_date: '2026-12-06', changed: true}"])

        tables = {}
        for create in client.create_table.call_args_list:
            table = create.kwargs["TableInput"]
            columns = {c["Name"]: c["Type"] for c in table["StorageDescriptor"]["Columns"]}
            tables.setdefault(table["Name"], []).append(columns)
        return tables

    def test_unpartitioned_model(self, registered):
        assert column_names(registered["events_flat"]) == [
            ["event_id", "run_date"],
            ["event_id", "total", "run_date"],
        ]

    def test_partitioned_model_read_with_union_by_name(self, registered):
        assert column_names(registered["events_union"]) == [["event_id"], ["event_id", "total"]]

    def test_partitioned_model_with_unchanged_columns(self, registered):
        columns = {"event_id": "int", "attrs": "struct<a:int,b:string>"}
        assert registered["events_unchanged"] == [columns, columns]

    def test_model_that_sets_return_stats_keeps_the_columns_of_its_view(self, registered):
        # DuckDB takes one of return_files and return_stats, so the files are not reported
        assert column_names(registered["events_return_stats"]) == [["event_id"], ["event_id"]]

    def test_partitioned_model_gains_a_column(self, registered):
        assert column_names(registered["events"]) == [["event_id"], ["event_id", "total"]]

    def test_gained_column_has_the_type_of_the_written_files(self, registered):
        assert registered["events"][1]["total"] == "double"

    def test_partitioned_model_drops_a_column(self, registered):
        assert column_names(registered["events_dropped"]) == [["event_id", "name"], ["event_id"]]

    def test_model_that_sets_return_files_itself(self, registered):
        assert column_names(registered["events_return_files"]) == [
            ["event_id"],
            ["event_id", "total"],
        ]


@pytest.mark.skip_profile("md")
class TestStoreRelationOverrideWithoutColumnList:
    """Only a partitioned Parquet model passes column_list to the store_relation macro."""

    @pytest.fixture(scope="class")
    def macros(self):
        return {"store_relation.sql": store_relation_without_column_list}

    @pytest.fixture(scope="class")
    def models(self, tmp_path_factory):
        root = tmp_path_factory.mktemp("store_relation_override")
        return {
            "events_flat.sql": unpartitioned_config.format(location=root / "events_flat.parquet")
            + gains_a_column_sql,
            "events_csv.sql": partitioned_config.format(
                location=root / "events_csv", format="csv", options="", extra=""
            )
            + gains_a_column_sql,
        }

    def test_unpartitioned_and_csv_models_are_stored(self, project, mocker):
        client = mocker.Mock()
        client.get_table.return_value = None
        mocker.patch.object(glue, "_get_glue_client", return_value=client)

        run_dbt(["run", "--vars", "{run_date: '2018-01-01'}"])

        stored = {c.kwargs["TableInput"]["Name"] for c in client.create_table.call_args_list}
        assert stored == {"events_flat", "events_csv"}
