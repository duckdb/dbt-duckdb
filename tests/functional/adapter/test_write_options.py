import os
import pytest
from dbt.tests.adapter.basic.files import (
    base_table_sql,
    model_base,
    schema_base_yml,
    seeds_base_csv,
)
from dbt.tests.util import (
    check_relation_types,
    check_relations_equal,
    check_result_nodes_by_name,
    relation_from_name,
    run_dbt,
)

config_write_csv_delim_options = """
  {{ config(materialized="external", format="csv", options={"delimiter": "|"}) }}
"""

config_write_codec_options = """
  {{ config(materialized="external", options={"codec": "zstd"}) }}
"""

config_write_partition_by_id = """
    {{ config(materialized="external", options={"partition_by": "id", "codec": "zstd"}) }}
"""

config_write_partition_by_id_name = """
    {{ config(materialized="external", options={"partition_by": "id, name"}) }}
"""

config_write_compressed_csv_location = """
    {{ config(materialized="external", location="{{ adapter.external_root() }}/compressed.csv.gz") }}
"""

csv_delim_options_sql = config_write_csv_delim_options + model_base
write_codec_options = config_write_codec_options + model_base
config_write_partition_by_id_sql = config_write_partition_by_id + model_base
config_write_partition_by_id_name_sql = config_write_partition_by_id_name + model_base
config_write_compressed_csv_location_sql = config_write_compressed_csv_location + model_base

config_write_upper_compressed_csv_location = """
    {{ config(materialized="external", location="{{ adapter.external_root() }}/UPPER.CSV.GZ") }}
"""
config_write_upper_compressed_csv_location_sql = config_write_upper_compressed_csv_location + model_base

# DuckDB's COPY options are case-insensitive, so upper-case option names must work too
config_write_upper_partition_by = """
    {{ config(materialized="external", options={"PARTITION_BY": "id, name", "CODEC": "zstd"}) }}
"""
config_write_upper_partition_by_sql = config_write_upper_partition_by + model_base

config_write_upper_format = """
    {{ config(materialized="external", options={"FORMAT": "csv", "DELIMITER": "|"}) }}
"""
config_write_upper_format_sql = config_write_upper_format + model_base

# DuckDB appends the compression extension to each CSV or JSON file it writes, so the
# view over a partitioned or per-thread output has to look for "*.csv.gz", not "*.csv"
config_write_compressed_partition_by = """
    {{ config(materialized="external", format="csv", options={"partition_by": "id", "compression": "gzip"}) }}
"""
config_write_compressed_partition_by_sql = config_write_compressed_partition_by + model_base

config_write_compressed_per_thread_output = """
    {{ config(materialized="external", format="json", options={"per_thread_output": "true", "compression": "zstd"}) }}
"""
config_write_compressed_per_thread_output_sql = config_write_compressed_per_thread_output + model_base


class BaseExternalMaterializations:

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "write_options")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "table_model.sql": base_table_sql,
            "csv_delim_options.sql": csv_delim_options_sql,
            "write_codec_options.sql": write_codec_options,
            "config_write_partition_by_id.sql": config_write_partition_by_id_sql,
            "config_write_partition_by_id_name.sql": config_write_partition_by_id_name_sql,
            "config_write_compressed_csv_location.sql": config_write_compressed_csv_location_sql,
            "config_write_upper_compressed_csv_location.sql": config_write_upper_compressed_csv_location_sql,
            "config_write_upper_partition_by.sql": config_write_upper_partition_by_sql,
            "config_write_upper_format.sql": config_write_upper_format_sql,
            "config_write_compressed_partition_by.sql": config_write_compressed_partition_by_sql,
            "config_write_compressed_per_thread_output.sql": config_write_compressed_per_thread_output_sql,
            "schema.yml": schema_base_yml,
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "base.csv": seeds_base_csv,
        }

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "base",
        }

    def test_base(self, project):

        # seed command
        results = run_dbt(["seed"])
        # seed result length
        assert len(results) == 1

        # run command
        results = run_dbt()
        # run result length
        assert len(results) == 11

        # names exist in result nodes
        check_result_nodes_by_name(
            results,
            [
                "table_model",
                "csv_delim_options",
                "write_codec_options",
                "config_write_partition_by_id",
                "config_write_partition_by_id_name",
                "config_write_compressed_csv_location",
                "config_write_upper_compressed_csv_location",
                "config_write_upper_partition_by",
                "config_write_upper_format",
                "config_write_compressed_partition_by",
                "config_write_compressed_per_thread_output",
            ],
        )

        # check relation types
        expected = {
            "base": "table",
            "table_model": "table",
            "csv_delim_options": "view",
            "write_codec_options": "view",
            "config_write_partition_by_id": "view",
            "config_write_partition_by_id_name": "view",
            "config_write_compressed_csv_location": "view",
            "config_write_upper_compressed_csv_location": "view",
            "config_write_upper_partition_by": "view",
            "config_write_upper_format": "view",
            "config_write_compressed_partition_by": "view",
            "config_write_compressed_per_thread_output": "view",
        }
        check_relation_types(project.adapter, expected)

        # base table rowcount
        relation = relation_from_name(project.adapter, "base")
        result = project.run_sql(f"select count(*) as num_rows from {relation}", fetch="one")
        assert result[0] == 10

        # relations_equal
        check_relations_equal(
            project.adapter,
            [
                "base",
                "csv_delim_options",
                "write_codec_options",
                "config_write_partition_by_id",
                "config_write_partition_by_id_name",
                "config_write_compressed_csv_location",
                "config_write_upper_compressed_csv_location",
                "config_write_upper_partition_by",
                "config_write_upper_format",
                "config_write_compressed_partition_by",
                "config_write_compressed_per_thread_output",
            ],
        )

        # partitioned outputs default to a directory without a file extension
        extroot = project.adapter.external_root()
        assert os.path.isdir(os.path.join(extroot, "config_write_partition_by_id"))
        assert os.path.isdir(os.path.join(extroot, "config_write_upper_partition_by"))
        # a format set in options gives the default file its extension, as the top-level format does
        assert os.path.isfile(os.path.join(extroot, "config_write_upper_format.csv"))

        # check relations in catalog
        catalog = run_dbt(["docs", "generate"])
        assert len(catalog.nodes) == 12
        assert len(catalog.sources) == 1


class TestExternalMaterializations(BaseExternalMaterializations):
    pass


empty_partition_by_sql = """
    {{ config(materialized="external", options={"partition_by": "id"}) }}
    select 1 as id, 'a' as name where false
"""

empty_per_thread_output_sql = """
    {{ config(materialized="external", options={"per_thread_output": true}) }}
    select 1 as id, 'a' as name where false
"""


class TestEmptyGlobbedExternalMaterializations:
    """Partitioned and per-thread outputs are read back through a glob, so an
    empty result still needs the sentinel row to leave a file behind."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "empty_globbed")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "empty_partition_by.sql": empty_partition_by_sql,
            "empty_per_thread_output.sql": empty_per_thread_output_sql,
        }

    def test_empty(self, project):
        results = run_dbt()
        assert len(results) == 2
        for name in ("empty_partition_by", "empty_per_thread_output"):
            relation = relation_from_name(project.adapter, name)
            result = project.run_sql(f"select count(*) from {relation}", fetch="one")
            assert result[0] == 0


# With overwrite_or_ignore the directory keeps the partitions of earlier runs
kept_partitions_sql = """
    {{ config(materialized="external", options={"partition_by": "id", "overwrite_or_ignore": true}) }}
    select * from (values (1, 'a'), (2, null)) t(id, name) where {{ var("rows", false) }}
"""


class TestEmptyExternalMaterializationKeepsOlderPartitions:
    """The filter that hides the sentinel row of an empty result drops only that
    row: a row of an older partition that has a NULL in one column stays."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "kept_partitions")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {"kept_partitions.sql": kept_partitions_sql}

    def test_empty_rebuild(self, project):
        relation = relation_from_name(project.adapter, "kept_partitions")
        count_sql = f"select count(*), count(name) from {relation}"

        run_dbt(["run", "--vars", "rows: true"])
        assert tuple(project.run_sql(count_sql, fetch="one")) == (2, 1)

        # the model now returns no rows, so its sentinel row is written beside the two partitions
        run_dbt(["run"])
        assert tuple(project.run_sql(count_sql, fetch="one")) == (2, 1)


per_thread_output_off_sql = """
    {{ config(materialized="external", options={"per_thread_output": false}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

per_thread_output_off_string_sql = """
    {{ config(materialized="external", options={"per_thread_output": "false"}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

per_thread_output_off_zero_sql = """
    {{ config(materialized="external", options={"per_thread_output": 0}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

# An empty Parquet file keeps its schema, so it is written without a sentinel row
per_thread_output_off_empty_sql = """
    {{ config(materialized="external", options={"per_thread_output": false}) }}
    select 1 as id, 'a' as name where false
"""

# file_size_bytes splits the output into a directory of files whether or not
# per_thread_output is on, so this model is still read back through a glob
per_thread_output_off_file_size_bytes_sql = """
    {{ config(materialized="external", format="csv", options={"per_thread_output": false, "file_size_bytes": 1000, "compression": "gzip"}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""


class TestPerThreadOutputOffExternalMaterializations:
    """per_thread_output set to false is DuckDB's default: one file at the
    location, which is read back from the location and not through a glob."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "per_thread_output_off")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "per_thread_output_off.sql": per_thread_output_off_sql,
            "per_thread_output_off_string.sql": per_thread_output_off_string_sql,
            "per_thread_output_off_zero.sql": per_thread_output_off_zero_sql,
            "per_thread_output_off_empty.sql": per_thread_output_off_empty_sql,
            "per_thread_output_off_file_size_bytes.sql": per_thread_output_off_file_size_bytes_sql,
        }

    def test_per_thread_output_off(self, project):
        results = run_dbt()
        assert len(results) == 5

        extroot = project.adapter.external_root()
        expected = {
            "per_thread_output_off": 2,
            "per_thread_output_off_string": 2,
            "per_thread_output_off_zero": 2,
            "per_thread_output_off_empty": 0,
        }
        for name, num_rows in expected.items():
            # one file at the location; for the empty model it holds no sentinel row
            location = os.path.join(extroot, f"{name}.parquet")
            assert os.path.isfile(location), name
            result = project.run_sql(f"select count(*) from read_parquet('{location}')", fetch="one")
            assert result[0] == num_rows, name

            relation = relation_from_name(project.adapter, name)
            result = project.run_sql(f"select count(*) from {relation}", fetch="one")
            assert result[0] == num_rows, name

        # a directory of files, read back through the glob
        name = "per_thread_output_off_file_size_bytes"
        assert os.path.isdir(os.path.join(extroot, f"{name}.csv")), name
        relation = relation_from_name(project.adapter, name)
        result = project.run_sql(f"select count(*) from {relation}", fetch="one")
        assert result[0] == 2, name


headerless_csv_sql = """
    {{ config(materialized="external", format="csv", options={"header": false}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

# Without a header row DuckDB's CSV sniffer takes the first row of an all-text
# file as the header
headerless_text_csv_sql = """
    {{ config(materialized="external", format="csv", options={"header": 0}) }}
    select 'NY' as state, 'New York' as city union all select 'CA', 'Los Angeles'
"""

headerless_empty_csv_sql = """
    {{ config(materialized="external", format="csv", options={"header": false}) }}
    select 1 as id, 'a' as name where false
"""

# The partition column is not in the files, DuckDB adds it from the paths
headerless_partitioned_csv_sql = """
    {{ config(materialized="external", format="csv", options={"header": "false", "partition_by": "id"}) }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

# write_partition_columns writes the partition column to the files as well
headerless_written_partition_csv_sql = """
    {{ config(materialized="external", format="csv",
              options={"header": false, "partition_by": "id", "write_partition_columns": true}) }}
    select 'a' as name, 1 as id, 'x' as code union all select 'b', 2, 'y'
"""

headerless_csv_downstream_sql = """
    select id, name from {{ ref('headerless_csv') }}
"""


class TestHeaderlessCsvExternalMaterializations:
    """A CSV written without a header is read back under the model's column names."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "headerless_csv")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "headerless_csv.sql": headerless_csv_sql,
            "headerless_text_csv.sql": headerless_text_csv_sql,
            "headerless_empty_csv.sql": headerless_empty_csv_sql,
            "headerless_partitioned_csv.sql": headerless_partitioned_csv_sql,
            "headerless_written_partition_csv.sql": headerless_written_partition_csv_sql,
            "headerless_csv_downstream.sql": headerless_csv_downstream_sql,
        }

    def test_headerless_csv(self, project):
        results = run_dbt()
        assert len(results) == 6

        expected = {
            "headerless_csv": [(1, "a"), (2, "b")],
            "headerless_text_csv": [("CA", "Los Angeles"), ("NY", "New York")],
            "headerless_empty_csv": [],
            "headerless_partitioned_csv": [(1, "a"), (2, "b")],
            "headerless_written_partition_csv": [(1, "a", "x"), (2, "b", "y")],
            "headerless_csv_downstream": [(1, "a"), (2, "b")],
        }
        columns = {
            "headerless_text_csv": "state, city",
            "headerless_written_partition_csv": "id, name, code",
        }
        for name, rows in expected.items():
            relation = relation_from_name(project.adapter, name)
            cols = columns.get(name, "id, name")
            result = project.run_sql(f"select {cols} from {relation} order by 1", fetch="all")
            assert [tuple(row) for row in result] == rows, name

        # the file's three columns are read under their own names, with none left over
        relation = relation_from_name(project.adapter, "headerless_written_partition_csv")
        result = project.run_sql(f"select column_name from (describe {relation})", fetch="all")
        assert [row[0] for row in result] == ["name", "id", "code"]

        # the files themselves have no header row
        extroot = project.adapter.external_root()
        with open(os.path.join(extroot, "headerless_text_csv.csv")) as f:
            assert f.readline().strip() == "NY,New York"


upper_case_format_sql = """
    {{ config(materialized="external", format="CSV") }}
    select 1 as id, 'a' as name union all select 2, 'b'
"""


class TestUpperCaseFormatExternalMaterializations:
    """The top-level format is case-insensitive, as the format in options is."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "upper_case_format")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        return {"upper_case_format.sql": upper_case_format_sql}

    def test_upper_case_format(self, project):
        results = run_dbt()
        assert len(results) == 1

        relation = relation_from_name(project.adapter, "upper_case_format")
        result = project.run_sql(f"select id, name from {relation} order by id", fetch="all")
        assert [tuple(row) for row in result] == [(1, "a"), (2, "b")]
