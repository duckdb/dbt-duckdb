import unittest
from argparse import Namespace
from unittest import mock

from dbt.flags import set_from_args
from dbt_common.clients.agate_helper import table_from_data_flat
from dbt_common.exceptions import CompilationError
from dbt.adapters.duckdb import DuckDBAdapter
from dbt.adapters.duckdb.column import DuckDBColumn
from tests.unit.utils import config_from_parts_or_dicts

class TestExternalUtils(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                }
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "config-version": 2,
        }

        self.config = config_from_parts_or_dicts(project_cfg, profile_cfg, cli_vars={})
        self._adapter = None

    @property
    def adapter(self):
        self.mock_mp_context = mock.MagicMock()
        if self._adapter is None:
            self._adapter = DuckDBAdapter(self.config, self.mock_mp_context)
        return self._adapter

    def test_external_csv_read_defaults_accepts_copy_aliases(self):
        for delimiter_key in ("DELIMITER", "DELIM", "SEP"):
            with self.subTest(delimiter_key=delimiter_key):
                defaults = self.adapter.external_csv_read_defaults(
                    {
                        delimiter_key: 7,
                        "Date_Format": "'%m/%d/%Y'",
                        "Timestamp_Format": "'%m/%d/%Y %H:%M:%S'",
                        "Quote": "'~'",
                        "Escape": "!",
                    },
                    {},
                )
                self.assertEqual(
                    defaults,
                    {
                        "delim": "7",
                        "dateformat": "%m/%d/%Y",
                        "timestampformat": "%m/%d/%Y %H:%M:%S",
                        "quote": "~",
                        "escape": "!",
                    },
                )

    def test_external_csv_read_defaults_respects_reader_aliases(self):
        defaults = self.adapter.external_csv_read_defaults(
            {
                "delimiter": "^",
                "dateformat": "'%m/%d/%Y'",
                "timestampformat": "'%m/%d/%Y %H:%M:%S'",
                "quote": "~",
                "escape": "!",
            },
            {
                "SEP": "|",
                "DATE_FORMAT": "%d/%m/%Y",
                "timestamp_format": "%d/%m/%Y %H:%M:%S",
                "QUOTE": '"',
                "escape": '"',
            },
        )
        self.assertEqual(defaults, {})

    def test_external_json_read_defaults_keep_only_date_formats(self):
        defaults = self.adapter.external_json_read_defaults(
            {
                "Date_Format": "'%m/%d/%Y'",
                "TIMESTAMPFORMAT": "'%m/%d/%Y %H:%M:%S'",
                "delimiter": "^",
                "quote": "~",
                "compression": "gzip",
            },
            {"auto_detect": True},
        )
        self.assertEqual(
            defaults,
            {"dateformat": "%m/%d/%Y", "timestampformat": "%m/%d/%Y %H:%M:%S"},
        )

    def test_external_json_read_defaults_respects_reader_aliases(self):
        defaults = self.adapter.external_json_read_defaults(
            {"dateformat": "'%m/%d/%Y'", "timestampformat": "'%m/%d/%Y %H:%M:%S'"},
            {"DATE_FORMAT": "%d/%m/%Y", "timestamp_format": "%d/%m/%Y %H:%M:%S"},
        )
        self.assertEqual(defaults, {})

    def test_external_write_options(self):
        data = [
            ("/tmp/test.csv", {}, "format csv, header 1"),
            ("./foo.parquet", {"codec": "zstd"}, "codec zstd, format parquet"),
            ("bar", {"delimiter": "|", "header": "0"}, "delimiter '|', header 0, format csv"),
            ("a.parquet", {"partition_by": "ds"}, "partition_by ds, format parquet"),
            ("b.csv", {"partition_by": "ds,category"}, "partition_by (ds,category), format csv, header 1"),
            ("/path/to/c.csv", {"null": "\\N"}, "null '\\N', format csv, header 1"),
            ("/tmp/d.csv.gz", {}, "format csv, compression gzip, header 1"),
            ("e.json.zst", {}, "format json, compression zstd"),
            ("/tmp/F.CSV.GZ", {}, "format csv, compression gzip, header 1"),
            ("g.csv.gz", {"compression": "none"}, "compression none, format csv, header 1"),
            ("h", {"FORMAT": "csv"}, "format csv, header 1"),
            ("h2", {"FORMAT": "CSV"}, "format CSV, header 1"),
            ("h3", {"DELIM": "|", "NULLSTR": "NA"}, "delim '|', nullstr 'NA', format csv, header 1"),
            ("i.csv", {"Delimiter": "|", "HEADER": "0"}, "delimiter '|', header 0, format csv"),
            ("j", {"PARTITION_BY": "ds,category"}, "partition_by (ds,category), format parquet"),
            ("k.csv", {"quote": "'"}, "quote '''', format csv, header 1"),
            ("l.csv", {"null": "it's null"}, "null 'it''s null', format csv, header 1"),
            ("m.csv", {"null": "'it''s null'"}, "null 'it''s null', format csv, header 1"),
        ]

        for (loc, opts, expected) in data:
            assert expected == self.adapter.external_write_options(loc, opts)
    

    def test_external_read_location(self):
        data = [
            ("bar", {"format": "csv", "delimiter": "|", "header": "0"}, "bar"),
            ("/tmp/a", {"partition_by": "ds", "format": "parquet"}, "/tmp/a/*/*.parquet"),
            ("b", {"partition_by": "ds,category"}, "b/*/*/*.parquet"),
            ("c", {"PARTITION_BY": "ds", "FORMAT": "csv"}, "c/*/*.csv"),
            ("d", {"Per_Thread_Output": "true"}, "d/*.parquet"),
            # DuckDB appends the compression extension to CSV and JSON files
            ("e", {"partition_by": "ds", "format": "csv", "compression": "gzip"}, "e/*/*.csv.gz"),
            ("f", {"per_thread_output": "true", "format": "json", "compression": "zstd"}, "f/*.json.zst"),
            ("g", {"PARTITION_BY": "ds", "FORMAT": "csv", "COMPRESSION": "GZIP"}, "g/*/*.csv.gz"),
            # a quoted value, as written in options={"compression": "'gzip'"}
            ("g2", {"partition_by": "ds", "format": "csv", "compression": "'gzip'"}, "g2/*/*.csv.gz"),
            ("g3", {"per_thread_output": "true", "format": "json", "compression": '"zstd"'}, "g3/*.json.zst"),
            # but not to Parquet, which compresses internally
            ("h", {"partition_by": "ds", "format": "parquet", "compression": "gzip"}, "h/*/*.parquet"),
            ("i", {"partition_by": "ds", "format": "csv", "compression": "none"}, "i/*/*.csv"),
            ("j", {"partition_by": "ds", "format": "csv", "compression": "auto"}, "j/*/*.csv"),
            # file_extension replaces the format's extension
            ("k", {"partition_by": "ds", "format": "csv", "file_extension": "txt"}, "k/*/*.txt"),
            ("l", {"partition_by": "ds", "format": "csv", "file_extension": ".txt", "compression": "gzip"}, "l/*/*.txt.gz"),
            ("m", {"partition_by": "ds", "format": "csv", "file_extension": "txt.gz", "compression": "gzip"}, "m/*/*.txt.gz"),
        ]
        for (loc, opts, expected) in data:
            assert expected == self.adapter.external_read_location(loc, opts), (loc, opts)

    def test_external_read_location_per_thread_output_off(self):
        # with per_thread_output off DuckDB writes one file at the location, as it
        # does without the option; an option value arrives rendered, as a string
        for value in ("False", "false", "0", "f", "no", "N", "'false'"):
            opts = {"per_thread_output": value}
            assert "n.parquet" == self.adapter.external_read_location("n.parquet", opts), opts

    def test_external_read_location_per_thread_output_off_with_split_files(self):
        # file_size_bytes and row_groups_per_file split the output into a directory
        # of files whether or not per_thread_output is on
        data = [
            ("a.parquet", {"per_thread_output": "False", "file_size_bytes": "1000"}, "a.parquet/*.parquet"),
            ("b.parquet", {"per_thread_output": "false", "row_groups_per_file": "1"}, "b.parquet/*.parquet"),
            ("c.csv", {"Per_Thread_Output": "0", "FILE_SIZE_BYTES": "1000", "format": "csv", "compression": "gzip"}, "c.csv/*.csv.gz"),
        ]
        for (loc, opts, expected) in data:
            assert expected == self.adapter.external_read_location(loc, opts), (loc, opts)

    def test_external_csv_read_names(self):
        columns = ["id", "Name", "ds"]
        data = [
            ({"format": "csv", "header": 1}, None),
            ({"format": "csv"}, None),
            ({"format": "csv", "header": "true"}, None),
            ({"format": "csv", "header": False}, ["id", "Name", "ds"]),
            ({"format": "csv", "header": "0"}, ["id", "Name", "ds"]),
            ({"format": "csv", "HEADER": "'false'"}, ["id", "Name", "ds"]),
            # the partition columns come from the hive paths, not the files
            ({"format": "csv", "header": 0, "partition_by": "ds"}, ["id", "Name"]),
            ({"format": "csv", "header": 0, "partition_by": "(DS, name)"}, ["id"]),
            # unless write_partition_columns wrote them to the files as well
            ({"format": "csv", "header": 0, "partition_by": "ds", "write_partition_columns": True}, ["id", "Name", "ds"]),
            ({"format": "csv", "header": 0, "partition_by": "ds", "WRITE_PARTITION_COLUMNS": "true"}, ["id", "Name", "ds"]),
            ({"format": "csv", "header": 0, "partition_by": "ds", "write_partition_columns": "false"}, ["id", "Name"]),
        ]
        for (opts, expected) in data:
            assert expected == self.adapter.external_csv_read_names(opts, columns), opts

    def test_external_hive_types(self):
        types = {"amount": "DECIMAL(10,2)"}
        data = [
            ({}, types),
            ({"union_by_name": False}, types),
            # DuckDB accepts hive_types alongside hive_partitioning turned on
            ({"hive_partitioning": True}, types),
            ({"HIVE_PARTITIONING": "true"}, types),
            ({"hive_partitioning": 1}, types),
            # and rejects them when it is turned off
            ({"hive_partitioning": False}, None),
            ({"hive_partitioning": "'false'"}, None),
            ({"Hive_Partitioning": 0}, None),
            ({"hive_partitioning": "no"}, None),
            # types set in the read options are kept
            ({"hive_types": {"amount": "VARCHAR"}}, None),
            ({"HIVE_TYPES_AUTOCAST": False}, None),
        ]
        for (opts, expected) in data:
            assert expected == self.adapter.external_hive_types(types, opts), opts
        assert self.adapter.external_hive_types({}, {}) is None

    def test_external_upstream_partition_types(self):
        from types import SimpleNamespace

        opts = {"partition_by": "(amount, flag)"}
        existing = [
            SimpleNamespace(column="id", dtype="INTEGER"),
            SimpleNamespace(column="amount", dtype="DECIMAL(10,2)"),
            SimpleNamespace(column="flag", dtype="BOOLEAN"),
        ]
        # No partition_by returns empty dict
        assert (
            self.adapter.external_upstream_partition_types(
                {}, {"amount": {"data_type": "DECIMAL(10,2)"}}, existing
            )
            == {}
        )
        # Existing view only
        assert self.adapter.external_upstream_partition_types(opts, {}, existing) == {
            "amount": "DECIMAL(10,2)",
            "flag": "BOOLEAN",
        }
        # YAML only
        yaml_only = {
            "id": {"name": "id", "data_type": "INTEGER"},
            "amount": {"name": "amount", "data_type": "decimal(10,2)"},
            "flag": {"name": "flag", "data_type": "boolean"},
        }
        assert self.adapter.external_upstream_partition_types(opts, yaml_only, []) == {
            "amount": "decimal(10,2)",
            "flag": "boolean",
        }
        # YAML overrides existing view (case-insensitive column match) and ignores blank data_type
        yaml_override = {
            "AMOUNT": {"name": "AMOUNT", "data_type": "  DECIMAL(18,4)  "},
            "flag": {"name": "flag", "data_type": "   "},
        }
        assert self.adapter.external_upstream_partition_types(opts, yaml_override, existing) == {
            "AMOUNT": "DECIMAL(18,4)",
            "flag": "BOOLEAN",
        }
        # Object-style YAML column entries work too
        yaml_objs = {"amount": SimpleNamespace(name="amount", data_type="NUMERIC(12,2)")}
        assert self.adapter.external_upstream_partition_types(opts, yaml_objs, existing) == {
            "amount": "NUMERIC(12,2)",
            "flag": "BOOLEAN",
        }

    def test_external_write_options_normalizes_keys_in_place(self):
        # the external materialization reads the format and compression back from the dict
        opts = {"FORMAT": "CSV", "COMPRESSION": "gzip"}
        self.adapter.external_write_options("out", opts)
        assert opts == {"format": "CSV", "compression": "gzip", "header": 1}

    def test_external_write_options_rejects_keys_that_differ_only_by_case(self):
        # render_write_options adds the legacy top-level format after the options dict
        opts = {"FORMAT": "parquet", "format": "csv"}
        with self.assertRaisesRegex(CompilationError, "'FORMAT' and 'format'"):
            self.adapter.external_write_options("out", opts)

    def test_normalize_options(self):
        self.assertEqual(
            self.adapter.normalize_options({"HEADER": True, "Compression": "gzip"}, "read option"),
            {"header": True, "compression": "gzip"},
        )
        with self.assertRaisesRegex(CompilationError, "'HEADER' and 'header'"):
            self.adapter.normalize_options({"HEADER": True, "header": False}, "read option")

    def test_external_csv_null_string(self):
        data = [
            ({"format": "csv"}, None),
            ({"format": "csv", "null": "NA"}, "NA"),
            ({"format": "csv", "null": "\\N"}, "\\N"),
            ({"format": "csv", "NULL": "'NULL'"}, "NULL"),
            ({"format": "csv", "nullstr": "-"}, "-"),
            ({"format": "csv", "NullStr": "'it''s null'"}, "it's null"),
            # an empty null string is DuckDB's default, which the reader already uses
            ({"format": "csv", "null": ""}, None),
            ({"format": "csv", "null": "''"}, None),
        ]
        for (opts, expected) in data:
            assert expected == self.adapter.external_csv_null_string(opts), opts

    def test_external_written_file(self):
        data = [
            # COPY ... (return_files true), as dbt returns it: the list is a JSON string
            (["Count", "Files"], [{"Count": 2, "Files": ["a/d=1/x.parquet", "a/d=2/y.parquet"]}], "a/d=1/x.parquet"),
            (["Count", "Files"], [{"Count": 0, "Files": []}], None),
            # a COPY that does not report its files
            (["Count"], [{"Count": 2}], None),
            (["Count", "Files"], [], None),
        ]
        for (names, rows, expected) in data:
            result = table_from_data_flat(rows, names)
            assert expected == self.adapter.external_written_file(result), rows

    def test_external_store_columns(self):
        def columns(*pairs):
            return [DuckDBColumn(column=name, dtype=dtype) for name, dtype in pairs]

        options = {"format": "parquet", "partition_by": "run_date"}
        view = columns(("event_id", "INTEGER"), ("name", "VARCHAR"), ("run_date", "DATE"))
        data = [
            # unchanged columns: the view's list, whatever types and order the file reads as
            (view, options, [("name", "VARCHAR"), ("event_id", "BIGINT"), ("run_date", "VARCHAR")], view),
            # a gained column follows the view's columns, with the file's type
            (
                view,
                options,
                [("event_id", "INTEGER"), ("total", "DOUBLE"), ("name", "VARCHAR"), ("run_date", "DATE")],
                view + columns(("total", "DOUBLE")),
            ),
            # a column the file no longer has is left out
            (view, options, [("event_id", "INTEGER"), ("run_date", "DATE")], columns(("event_id", "INTEGER"), ("run_date", "DATE"))),
            # names are matched in any case, and the view's entry is the one kept
            (view, options, [("EVENT_ID", "INTEGER"), ("Name", "VARCHAR"), ("run_date", "DATE")], view),
            # a partition column the file's path did not give stays as the view has it
            (view, options, [("event_id", "INTEGER"), ("name", "VARCHAR")], view),
            # and one the view does not have is not added
            (
                columns(("event_id", "INTEGER")),
                {"format": "parquet", "PARTITION_BY": '(Year, "month")'},
                [("event_id", "INTEGER"), ("year", "BIGINT"), ("month", "BIGINT")],
                columns(("event_id", "INTEGER")),
            ),
        ]
        for (view_columns, opts, written, expected) in data:
            result = self.adapter.external_store_columns(view_columns, columns(*written), opts)
            assert expected == result, written
