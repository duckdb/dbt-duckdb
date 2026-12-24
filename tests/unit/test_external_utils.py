import unittest

from dbt_common.clients.agate_helper import table_from_data_flat
from dbt_common.exceptions import CompilationError

from dbt.adapters.duckdb.column import DuckDBColumn
from dbt.adapters.duckdb.external import _CSV_READ_OPTION_ALIASES
from dbt.adapters.duckdb.external import _csv_null_string
from dbt.adapters.duckdb.external import _csv_read_names
from dbt.adapters.duckdb.external import _DATE_READ_OPTION_ALIASES
from dbt.adapters.duckdb.external import _hive_types
from dbt.adapters.duckdb.external import _read_defaults
from dbt.adapters.duckdb.external import build_external_plan
from dbt.adapters.duckdb.external import ExternalModelPlan
from dbt.adapters.duckdb.utils import normalize_options


class TestExternalPlan(unittest.TestCase):
    def test_csv_read_defaults_accepts_copy_aliases(self):
        for delimiter_key in ("DELIMITER", "DELIM", "SEP"):
            with self.subTest(delimiter_key=delimiter_key):
                plan = build_external_plan(
                    "out.csv",
                    {
                        delimiter_key: 7,
                        "Date_Format": "'%m/%d/%Y'",
                        "Timestamp_Format": "'%m/%d/%Y %H:%M:%S'",
                        "Quote": "'~'",
                        "Escape": "!",
                    },
                )
                defaults = _read_defaults(plan.options, {}, _CSV_READ_OPTION_ALIASES)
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

    def test_csv_read_defaults_respects_reader_aliases(self):
        plan = build_external_plan(
            "out.csv",
            {
                "delimiter": "^",
                "dateformat": "'%m/%d/%Y'",
                "timestampformat": "'%m/%d/%Y %H:%M:%S'",
                "quote": "~",
                "escape": "!",
            },
        )
        defaults = _read_defaults(
            plan.options,
            {
                "SEP": "|",
                "DATE_FORMAT": "%d/%m/%Y",
                "timestamp_format": "%d/%m/%Y %H:%M:%S",
                "QUOTE": '"',
                "escape": '"',
            },
            _CSV_READ_OPTION_ALIASES,
        )
        self.assertEqual(defaults, {})

    def test_json_read_defaults_keep_only_date_formats(self):
        plan = build_external_plan(
            "out.json",
            {
                "Date_Format": "'%m/%d/%Y'",
                "TIMESTAMPFORMAT": "'%m/%d/%Y %H:%M:%S'",
                "delimiter": "^",
                "quote": "~",
                "compression": "gzip",
            },
        )
        defaults = _read_defaults(
            plan.options,
            {"auto_detect": True},
            _DATE_READ_OPTION_ALIASES,
        )
        self.assertEqual(
            defaults,
            {"dateformat": "%m/%d/%Y", "timestampformat": "%m/%d/%Y %H:%M:%S"},
        )

    def test_json_read_defaults_respects_reader_aliases(self):
        plan = build_external_plan(
            "out.json",
            {"dateformat": "'%m/%d/%Y'", "timestampformat": "'%m/%d/%Y %H:%M:%S'"},
        )
        defaults = _read_defaults(
            plan.options,
            {"DATE_FORMAT": "%d/%m/%Y", "timestamp_format": "%d/%m/%Y %H:%M:%S"},
            _DATE_READ_OPTION_ALIASES,
        )
        self.assertEqual(defaults, {})

    def test_write_options(self):
        data = [
            ("/tmp/test.csv", {}, "format csv, header 1"),
            ("./foo.parquet", {"codec": "zstd"}, "codec zstd, format parquet"),
            ("bar", {"delimiter": "|", "header": "0"}, "delimiter '|', header 0, format csv"),
            ("a.parquet", {"partition_by": "ds"}, "partition_by ds, format parquet"),
            (
                "b.csv",
                {"partition_by": "ds,category"},
                "partition_by (ds,category), format csv, header 1",
            ),
            ("/path/to/c.csv", {"null": "\\N"}, "null '\\N', format csv, header 1"),
            ("/tmp/d.csv.gz", {}, "format csv, compression gzip, header 1"),
            ("e.json.zst", {}, "format json, compression zstd"),
            ("/tmp/F.CSV.GZ", {}, "format csv, compression gzip, header 1"),
            ("g.csv.gz", {"compression": "none"}, "compression none, format csv, header 1"),
            ("h", {"FORMAT": "csv"}, "format csv, header 1"),
            ("h2", {"FORMAT": "CSV"}, "format CSV, header 1"),
            (
                "h3",
                {"DELIM": "|", "NULLSTR": "NA"},
                "delim '|', nullstr 'NA', format csv, header 1",
            ),
            ("i.csv", {"Delimiter": "|", "HEADER": "0"}, "delimiter '|', header 0, format csv"),
            ("j", {"PARTITION_BY": "ds,category"}, "partition_by (ds,category), format parquet"),
            ("k.csv", {"quote": "'"}, "quote '''', format csv, header 1"),
            ("l.csv", {"null": "it's null"}, "null 'it''s null', format csv, header 1"),
            ("m.csv", {"null": "'it''s null'"}, "null 'it''s null', format csv, header 1"),
        ]

        for loc, opts, expected in data:
            assert expected == build_external_plan(loc, opts).write_options

    def test_read_location(self):
        data = [
            ("bar", {"format": "csv", "delimiter": "|", "header": "0"}, "bar"),
            ("/tmp/a", {"partition_by": "ds", "format": "parquet"}, "/tmp/a/*/*.parquet"),
            ("b", {"partition_by": "ds,category"}, "b/*/*/*.parquet"),
            ("c", {"PARTITION_BY": "ds", "FORMAT": "csv"}, "c/*/*.csv"),
            ("d", {"Per_Thread_Output": "true"}, "d/*.parquet"),
            # DuckDB appends the compression extension to CSV and JSON files
            ("e", {"partition_by": "ds", "format": "csv", "compression": "gzip"}, "e/*/*.csv.gz"),
            (
                "f",
                {"per_thread_output": "true", "format": "json", "compression": "zstd"},
                "f/*.json.zst",
            ),
            ("g", {"PARTITION_BY": "ds", "FORMAT": "csv", "COMPRESSION": "GZIP"}, "g/*/*.csv.gz"),
            # a quoted value, as written in options={"compression": "'gzip'"}
            (
                "g2",
                {"partition_by": "ds", "format": "csv", "compression": "'gzip'"},
                "g2/*/*.csv.gz",
            ),
            (
                "g3",
                {"per_thread_output": "true", "format": "json", "compression": '"zstd"'},
                "g3/*.json.zst",
            ),
            # but not to Parquet, which compresses internally
            (
                "h",
                {"partition_by": "ds", "format": "parquet", "compression": "gzip"},
                "h/*/*.parquet",
            ),
            ("i", {"partition_by": "ds", "format": "csv", "compression": "none"}, "i/*/*.csv"),
            ("j", {"partition_by": "ds", "format": "csv", "compression": "auto"}, "j/*/*.csv"),
            # file_extension replaces the format's extension
            ("k", {"partition_by": "ds", "format": "csv", "file_extension": "txt"}, "k/*/*.txt"),
            (
                "l",
                {
                    "partition_by": "ds",
                    "format": "csv",
                    "file_extension": ".txt",
                    "compression": "gzip",
                },
                "l/*/*.txt.gz",
            ),
            (
                "m",
                {
                    "partition_by": "ds",
                    "format": "csv",
                    "file_extension": "txt.gz",
                    "compression": "gzip",
                },
                "m/*/*.txt.gz",
            ),
        ]
        for loc, opts, expected in data:
            assert expected == build_external_plan(loc, opts).read_location, (loc, opts)

    def test_read_location_per_thread_output_off(self):
        # with per_thread_output off DuckDB writes one file at the location, as it
        # does without the option; an option value arrives rendered, as a string
        for value in ("False", "false", "0", "f", "no", "N", "'false'"):
            opts = {"per_thread_output": value}
            assert "n.parquet" == build_external_plan("n.parquet", opts).read_location, opts

    def test_read_location_per_thread_output_off_with_split_files(self):
        # file_size_bytes and row_groups_per_file split the output into a directory
        # of files whether or not per_thread_output is on
        data = [
            (
                "a.parquet",
                {"per_thread_output": "False", "file_size_bytes": "1000"},
                "a.parquet/*.parquet",
            ),
            (
                "b.parquet",
                {"per_thread_output": "false", "row_groups_per_file": "1"},
                "b.parquet/*.parquet",
            ),
            (
                "c.csv",
                {
                    "Per_Thread_Output": "0",
                    "FILE_SIZE_BYTES": "1000",
                    "format": "csv",
                    "compression": "gzip",
                },
                "c.csv/*.csv.gz",
            ),
            # and also when per_thread_output is omitted altogether (issue #1043)
            (
                "d.parquet",
                {"file_size_bytes": "1000"},
                "d.parquet/*.parquet",
            ),
            (
                "e.parquet",
                {"row_groups_per_file": "1"},
                "e.parquet/*.parquet",
            ),
            (
                "f.csv",
                {"file_size_bytes": "1000", "format": "csv", "compression": "gzip"},
                "f.csv/*.csv.gz",
            ),
        ]
        for loc, opts, expected in data:
            assert expected == build_external_plan(loc, opts).read_location, (loc, opts)

    def test_csv_read_names(self):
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
            (
                {
                    "format": "csv",
                    "header": 0,
                    "partition_by": "ds",
                    "write_partition_columns": True,
                },
                ["id", "Name", "ds"],
            ),
            (
                {
                    "format": "csv",
                    "header": 0,
                    "partition_by": "ds",
                    "WRITE_PARTITION_COLUMNS": "true",
                },
                ["id", "Name", "ds"],
            ),
            (
                {
                    "format": "csv",
                    "header": 0,
                    "partition_by": "ds",
                    "write_partition_columns": "false",
                },
                ["id", "Name"],
            ),
        ]
        for opts, expected in data:
            plan = build_external_plan("out.csv", opts)
            assert expected == _csv_read_names(plan.options, columns), opts

    def test_hive_types(self):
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
        for opts, expected in data:
            normalized = normalize_options(opts, error_cls=CompilationError, context="read option")
            assert expected == _hive_types(types, normalized), opts
        assert _hive_types({}, {}) is None

    def test_build_external_plan_does_not_mutate_input_options(self):
        opts = {"FORMAT": "CSV", "COMPRESSION": "gzip"}
        plan = build_external_plan("out", opts)
        self.assertEqual(opts, {"FORMAT": "CSV", "COMPRESSION": "gzip"})
        self.assertEqual(plan.options, {"format": "CSV", "compression": "gzip", "header": 1})
        self.assertEqual(plan.format, "csv")

    def test_build_external_plan_rejects_case_duplicate_keys(self):
        opts = {"FORMAT": "parquet", "format": "csv"}
        with self.assertRaisesRegex(CompilationError, "'FORMAT' and 'format'"):
            build_external_plan("out", opts)

    def test_format_override_beats_options_regardless_of_case(self):
        plan = build_external_plan("out", {"FORMAT": "parquet"}, format_override="csv")
        self.assertEqual(plan.format, "csv")
        self.assertEqual(plan.write_options, "format csv, header 1")

    def test_invalid_format_override_raises_compilation_error(self):
        with self.assertRaisesRegex(CompilationError, "Invalid format: xml"):
            build_external_plan("out", {}, format_override="xml")

    def test_csv_null_string(self):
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
        for opts, expected in data:
            plan = build_external_plan("out.csv", opts)
            assert expected == _csv_null_string(plan.options), opts

    def test_first_written_file(self):
        data = [
            # COPY ... (return_files true), as dbt returns it: the list is a JSON string
            (
                ["Count", "Files"],
                [{"Count": 2, "Files": ["a/d=1/x.parquet", "a/d=2/y.parquet"]}],
                "a/d=1/x.parquet",
            ),
            (["Count", "Files"], [{"Count": 0, "Files": []}], None),
            # a COPY that does not report its files
            (["Count"], [{"Count": 2}], None),
            (["Count", "Files"], [], None),
        ]
        for names, rows, expected in data:
            result = table_from_data_flat(rows, names)
            assert expected == ExternalModelPlan.first_written_file(result), rows

    def test_store_columns(self):
        def columns(*pairs):
            return [DuckDBColumn(column=name, dtype=dtype) for name, dtype in pairs]

        options = {"format": "parquet", "partition_by": "run_date"}
        view = columns(("event_id", "INTEGER"), ("name", "VARCHAR"), ("run_date", "DATE"))
        data = [
            # unchanged columns: the view's list, whatever types and order the file reads as
            (
                view,
                options,
                [("name", "VARCHAR"), ("event_id", "BIGINT"), ("run_date", "VARCHAR")],
                view,
            ),
            # a gained column follows the view's columns, with the file's type
            (
                view,
                options,
                [
                    ("event_id", "INTEGER"),
                    ("total", "DOUBLE"),
                    ("name", "VARCHAR"),
                    ("run_date", "DATE"),
                ],
                view + columns(("total", "DOUBLE")),
            ),
            # a column the file no longer has is left out
            (
                view,
                options,
                [("event_id", "INTEGER"), ("run_date", "DATE")],
                columns(("event_id", "INTEGER"), ("run_date", "DATE")),
            ),
            # names are matched in any case, and the view's entry is the one kept
            (
                view,
                options,
                [("EVENT_ID", "INTEGER"), ("Name", "VARCHAR"), ("run_date", "DATE")],
                view,
            ),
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
        for view_columns, opts, written, expected in data:
            plan = build_external_plan("out", opts)
            result = plan.store_columns(view_columns, columns(*written))
            assert [(c.column, c.dtype) for c in result] == [
                (c.column, c.dtype) for c in expected
            ], (opts, written)

    def test_read_sql_renders_csv_options_names_and_hive_types(self):
        plan = build_external_plan(
            "/tmp/out",
            {
                "format": "csv",
                "delimiter": "|",
                "header": 0,
                "null": "NA",
                "compression": "gzip",
                "partition_by": "ds",
            },
        )
        cols = [
            DuckDBColumn(column="id", dtype="INTEGER"),
            DuckDBColumn(column="ds", dtype="DATE"),
        ]
        sql = plan.read_sql(cols)
        self.assertEqual(
            sql,
            "read_csv('/tmp/out/*/*.csv.gz', auto_detect=True, delim='|', "
            "nullstr='NA', compression='gzip', header=False, "
            "names=['id'], hive_types={'ds': 'DATE'})",
        )

    def test_read_sql_unquotes_quoted_compression_option(self):
        plan = build_external_plan(
            "/tmp/out",
            {"format": "csv", "compression": "'gzip'", "partition_by": "ds"},
        )
        self.assertEqual(
            plan.read_sql(),
            "read_csv('/tmp/out/*/*.csv.gz', auto_detect=True, compression='gzip')",
        )

    def test_build_external_plan_rejects_case_duplicate_read_options(self):
        with self.assertRaisesRegex(CompilationError, "'HEADER' and 'header'"):
            build_external_plan(
                "/tmp/out.csv",
                {"format": "csv"},
                csv_read_options={"HEADER": True, "header": False},
            )

    def test_external_plan_options_are_immutable(self):
        plan = build_external_plan("/tmp/out.csv", {"format": "csv"})
        with self.assertRaises(TypeError):
            plan.options["format"] = "parquet"  # type: ignore[index]
        with self.assertRaises(TypeError):
            plan.read_options["auto_detect"] = False  # type: ignore[index]

    def test_view_columns_sql_escapes_identifiers(self):
        from types import SimpleNamespace

        plan = build_external_plan("/tmp/out", {"format": "parquet", "partition_by": "amount"})
        rel = SimpleNamespace(database="my'db", schema="sch'ema", identifier="tbl'1")
        self.assertEqual(
            plan.view_columns_sql(rel),
            "select column_name, data_type from duckdb_columns() "
            "where lower(database_name) = lower('my''db') "
            "and lower(schema_name) = lower('sch''ema') "
            "and lower(table_name) = lower('tbl''1') "
            "order by column_index",
        )
        none_rel = SimpleNamespace(database=None, schema=None, identifier=None)
        self.assertIn("lower(database_name) = lower('')", plan.view_columns_sql(none_rel))

    def test_upstream_partition_types_precedence_and_filtering(self):
        plan = build_external_plan(
            "/tmp/out",
            {"format": "parquet", "partition_by": "amount, flag"},
        )
        existing = [
            ("amount", "DECIMAL(10,2)"),
            DuckDBColumn(column="FLAG", dtype="BOOLEAN"),
            ("ignored_col", "VARCHAR"),
        ]
        yaml_cols = {
            "Amount": {"name": "Amount", "data_type": " DOUBLE "},
            "other": {"name": "other", "data_type": "INTEGER"},
        }
        resolved = plan.upstream_partition_types(yaml_cols, existing)
        self.assertEqual(resolved, {"Amount": "DOUBLE", "FLAG": "BOOLEAN"})

    def test_read_sql_with_explicit_partition_types_and_overrides(self):
        plan = build_external_plan(
            "/tmp/out",
            {"format": "parquet", "partition_by": "amount"},
        )
        self.assertEqual(
            plan.read_sql(partition_types={"amount": "DECIMAL(10,2)"}),
            "read_parquet('/tmp/out/*/*.parquet', union_by_name=False, "
            "hive_types={'amount': 'DECIMAL(10,2)'})",
        )

        with_hive_types = build_external_plan(
            "/tmp/out",
            {"format": "parquet", "partition_by": "amount"},
            parquet_read_options={"union_by_name": False, "hive_types": {"amount": "VARCHAR"}},
        )
        self.assertNotIn(
            "DECIMAL",
            with_hive_types.read_sql(partition_types={"amount": "DECIMAL(10,2)"}),
        )

        with_autocast = build_external_plan(
            "/tmp/out",
            {"format": "parquet", "partition_by": "amount"},
            parquet_read_options={"union_by_name": False, "hive_types_autocast": False},
        )
        self.assertNotIn(
            "hive_types=",
            with_autocast.read_sql(partition_types={"amount": "DECIMAL(10,2)"}),
        )

        no_hive = build_external_plan(
            "/tmp/out",
            {"format": "parquet", "partition_by": "amount"},
            parquet_read_options={"union_by_name": False, "hive_partitioning": False},
        )
        self.assertNotIn(
            "hive_types=",
            no_hive.read_sql(partition_types={"amount": "DECIMAL(10,2)"}),
        )
