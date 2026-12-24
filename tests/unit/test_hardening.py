"""Unit tests for SQL identifier/literal hardening and credential redaction."""

import ast
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import jinja2
import pytest
from dbt_common.exceptions import CompilationError
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.duckdb import extension_repositories as er
from dbt.adapters.duckdb.credentials import Attachment
from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.credentials import Extension
from dbt.adapters.duckdb.credentials import PluginConfig
from dbt.adapters.duckdb.environments import Environment
from dbt.adapters.duckdb.environments.flights import FlightRunner
from dbt.adapters.duckdb.environments.flights import settings_statements
from dbt.adapters.duckdb.environments.local import LocalEnvironment
from dbt.adapters.duckdb.external import build_external_plan
from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.secrets import Secret
from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import is_quoted_sql_string
from dbt.adapters.duckdb.utils import quote_identifier
from dbt.adapters.duckdb.utils import redact_credentials
from dbt.adapters.duckdb.utils import redact_url_or_dsn
from dbt.adapters.duckdb.utils import SourceConfig
from dbt.adapters.duckdb.utils import validate_sql_identifier


class TestSqlUtils:
    def test_quote_identifier(self):
        assert quote_identifier("foo") == '"foo"'
        assert quote_identifier('a"b') == '"a""b"'
        assert quote_identifier("my table") == '"my table"'

    def test_validate_sql_identifier(self):
        assert validate_sql_identifier("valid_name_1") == "valid_name_1"
        assert validate_sql_identifier("_private") == "_private"
        for bad in ("", "1abc", "a b", "a;DROP TABLE x", "a'b", 'a"b', "a-b"):
            with pytest.raises(DbtRuntimeError, match="Invalid identifier"):
                validate_sql_identifier(bad)

    def test_is_quoted_sql_string(self):
        assert is_quoted_sql_string("'hello'") is True
        assert is_quoted_sql_string("'it''s ok'") is True
        assert is_quoted_sql_string("  'hello'  ") is True
        assert is_quoted_sql_string("'") is False
        assert is_quoted_sql_string("hello") is False
        assert is_quoted_sql_string("'a' ; 'b'") is False
        assert is_quoted_sql_string('"hello"') is False
        assert is_quoted_sql_string('"hello"', allow_double=True) is True
        assert is_quoted_sql_string('"a""b"', allow_double=True) is True
        assert is_quoted_sql_string('"a" ; "b"', allow_double=True) is False


class TestCredentialRedaction:
    def test_redact_url_or_dsn(self):
        assert (
            redact_url_or_dsn("postgresql://alice:s3cr3t@db.example.com:5432/prod")
            == "postgresql://alice:***@db.example.com:5432/prod"
        )
        assert (
            redact_url_or_dsn("md:my_db?motherduck_token=tok_123&user=alice")
            == "md:my_db?motherduck_token=***&user=alice"
        )
        assert (
            redact_url_or_dsn("host=localhost user=alice password=my_pw dbname=prod")
            == "host=localhost user=alice password=*** dbname=prod"
        )
        assert (
            redact_url_or_dsn("host=localhost password='my ''secret'' pw' dbname=prod")
            == "host=localhost password=*** dbname=prod"
        )
        # Normal paths are untouched
        assert redact_url_or_dsn(":memory:") == ":memory:"
        assert redact_url_or_dsn("/tmp/analytics.duckdb") == "/tmp/analytics.duckdb"
        assert redact_url_or_dsn("C:\\Users\\test\\data.duckdb") == "C:\\Users\\test\\data.duckdb"

    def test_redact_credentials_does_not_mutate_input(self):
        original = {
            "threads": 4,
            "s3_secret_access_key": "top-secret",
            "motherduck_token": "md_tok",
            "nested": [{"dsn": "postgresql://u:pw@host/db"}],
        }
        redacted = redact_credentials(original)
        assert redacted["threads"] == 4
        assert redacted["s3_secret_access_key"] == "***"
        assert redacted["motherduck_token"] == "***"
        assert redacted["nested"] == [{"dsn": "postgresql://u:***@host/db"}]
        # Caller dict is unchanged
        assert original["s3_secret_access_key"] == "top-secret"
        assert original["motherduck_token"] == "md_tok"

    def test_credentials_connection_info_redacts_secrets(self):
        creds = DuckDBCredentials(
            path="md:my_db?motherduck_token=tok_path",
            motherduck_token="tok_setting",
            settings={"threads": 4, "s3_secret_access_key": "aws_secret"},
            attach=[
                Attachment(
                    path="postgresql://alice:pg_pass@localhost/mydb",
                    type="postgres",
                    alias="pg",
                )
            ],
            plugins=[
                PluginConfig(
                    module="postgres",
                    config={"dsn": "host=localhost password=plugin_pw dbname=prod"},
                )
            ],
        )
        info = dict(creds.connection_info())
        serialized = json.dumps(info, default=str)
        for secret in ("tok_path", "tok_setting", "aws_secret", "pg_pass", "plugin_pw"):
            assert secret not in serialized
        assert info["settings"]["threads"] == 4
        assert info["settings"]["s3_secret_access_key"] == "***"
        assert info["settings"]["motherduck_token"] == "***"
        # Original credentials remain intact for actual connections
        assert creds.settings["s3_secret_access_key"] == "aws_secret"
        assert creds.settings["motherduck_token"] == "tok_setting"

    def test_postgres_plugin_redacts_dsn_and_does_not_log_config_secrets(self, mocker):
        from dbt.adapters.duckdb.plugins import postgres

        info_spy = mocker.spy(postgres.Plugin.logger, "info")
        debug_spy = mocker.spy(postgres.Plugin.logger, "debug")

        plugin = BasePlugin.create(
            "postgres",
            config={
                "dsn": "postgresql://alice:super_secret_pw@localhost:5432/mydb",
                "s3_secret_access_key": "merged_aws_secret",
            },
        )
        conn = mocker.Mock()
        plugin.configure_connection(conn)

        logged_messages = [
            call.args[0] % call.args[1:] if len(call.args) > 1 else str(call.args[0])
            for call in list(info_spy.call_args_list) + list(debug_spy.call_args_list)
        ]
        joined = "\n".join(logged_messages)
        assert "super_secret_pw" not in joined
        assert "merged_aws_secret" not in joined
        assert "postgresql://alice:***@localhost:5432/mydb" in joined
        # initialize() should only run once (not twice via __init__)
        init_logs = [m for m in logged_messages if "PostgreSQL plugin initialized" in m]
        assert len(init_logs) == 1


class TestPythonSqlBuildersHardening:
    def test_attachment_rejects_invalid_identifiers_and_escapes_quote_bypass(self):
        with pytest.raises(DbtRuntimeError, match="Invalid attachment alias"):
            Attachment(path="/tmp/a.db", alias="bad; alias").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid attachment type"):
            Attachment(path="/tmp/a.db", type="duckdb; DROP TABLE x").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid attachment secret"):
            Attachment(path="/tmp/a.db", secret="sec; ret").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid attachment option"):
            Attachment(path="/tmp/a.db", options={"bad key": "v"}).to_sql()

        # Interior unescaped quote bypass is escaped rather than passed through raw
        bypass = "'foo'); SELECT 1; --'"
        sql = Attachment(path="/tmp/a.db", options={"data_path": bypass}).to_sql()
        assert f"DATA_PATH '{escape_sql_string(bypass)}'" in sql
        assert len(duckdb.extract_statements(sql)) == 1

    def test_secret_rejects_invalid_identifiers_and_quotes_string_headers(self):
        with pytest.raises(DbtRuntimeError, match="Invalid secret name"):
            Secret.create("s3", name="bad;name").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid secret type"):
            Secret.create("s3; DROP TABLE x").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid secret provider"):
            Secret.create("s3", provider="config; DROP TABLE x").to_sql()
        with pytest.raises(DbtRuntimeError, match="Invalid secret option"):
            Secret.create("s3", **{"bad key": "val"}).to_sql()

        sql = Secret.create("s3", extra_http_headers="raw'val").to_sql()
        assert "extra_http_headers 'raw''val'" in sql

    def test_extension_install_validates_name_and_escapes_repo(self):
        conn = MagicMock()
        with pytest.raises(DbtRuntimeError, match="Invalid extension name"):
            er.install_and_load_extension(conn, Extension(name="h3; DROP TABLE x", repo="core"))

        er.install_and_load_extension(conn, Extension(name="ext", repo="'a' ; 'b'"))
        conn.execute.assert_called_once_with("install ext from '''a'' ; ''b'''")

    def test_external_plan_validates_keys_and_escapes_read_options(self):
        with pytest.raises(CompilationError, match="Invalid write option"):
            build_external_plan("out.csv", {"bad key": "1"})

        # Interior unescaped quote bypass in _QUOTED_WRITE_OPTIONS is escaped
        bypass = "'a'); COPY (SELECT 1) TO 'x'"
        plan = build_external_plan("out.csv", {"null": bypass})
        assert f"null '{escape_sql_string(bypass)}'" in plan.write_options

        # User-supplied read_options string values are escaped
        plan_read = build_external_plan(
            "out.csv",
            {"format": "csv"},
            csv_read_options={"nullstr": "it's"},
        )
        assert "nullstr='it''s'" in plan_read.read_sql()

        # Write-derived defaults with quotes are escaped once, not twice
        plan_default = build_external_plan("out.csv", {"format": "csv", "null": "it's"})
        assert "nullstr='it''s'" in plan_default.read_sql()

        # Invalid read option keys are rejected
        bad_read = build_external_plan(
            "out.csv",
            {"format": "csv"},
            csv_read_options={"bad key": "x"},
        )
        with pytest.raises(CompilationError, match="Invalid read option"):
            bad_read.read_sql()

    def test_settings_validate_keys(self):
        with pytest.raises(DbtRuntimeError, match="Invalid setting"):
            Environment._set(MagicMock(), "bad;key", "val")
        with pytest.raises(DbtRuntimeError, match="Invalid setting"):
            settings_statements({"bad;key": "val"})

    def test_local_load_source_quotes_identifiers_and_validates_materialization(self):
        import pyarrow as pa

        class FakePlugin(BasePlugin):
            def load(self, source_config):
                return pa.table({"a": [1]})

        creds = DuckDBCredentials()
        env = LocalEnvironment(creds)
        env._plugins["fake"] = FakePlugin("fake", {})

        bad_source = SourceConfig(
            name="s",
            identifier="tbl",
            schema="sch",
            database=None,
            meta={"materialization": "table; DROP TABLE x"},
            tags=[],
        )
        with pytest.raises(DbtRuntimeError, match="Invalid source materialization"):
            env.load_source("fake", bad_source)

        weird_source = SourceConfig(
            name="s",
            identifier='my "tbl"',
            schema="my schema",
            database=None,
            meta={"materialization": "table"},
            tags=[],
        )
        env.load_source("fake", weird_source)
        handle = env.handle()
        rows = handle.cursor().execute('SELECT a FROM "my schema"."my ""tbl"""').fetchall()
        assert rows == [(1,)]
        handle.close()
        env.close()

    def test_flight_runner_escapes_flight_id_and_coerces_log_lines(self):
        from dbt.adapters.duckdb.credentials import FlightConfig

        runner = FlightRunner(FlightConfig(log_lines=10))
        cursor = MagicMock()
        cursor.execute.return_value.fetchall.return_value = [("line1",)]
        out = runner._log_tail(cursor, "id'1", 2)
        assert out == "line1"
        sql = cursor.execute.call_args.args[0]
        assert "flight_id := 'id''1'" in sql
        assert '"limit" := 10' in sql


class TestAdaptersMacroHardening:
    def _load_macro_module(self):
        with open("dbt/include/duckdb/macros/adapters.sql") as f:
            source = f.read()
        env = jinja2.Environment(extensions=["jinja2.ext.do"])
        env.filters["tojson"] = json.dumps
        adapter = SimpleNamespace(
            escape_sql_string=escape_sql_string,
            quote=quote_identifier,
            catalog_supports_native_partitioned_by=lambda _r: False,
            is_ducklake=lambda _r: True,
        )
        return env.from_string(source).make_module(
            {
                "adapter": adapter,
                "config": {},
                "exceptions": SimpleNamespace(raise_compiler_error=RuntimeError),
                "return": lambda x: x,
            }
        )

    def test_py_write_table_produces_valid_python_for_quoted_identifier(self):
        mod = self._load_macro_module()
        rel = SimpleNamespace(
            identifier="bad'); import os; #",
            __str__=lambda self: '"main"."main"."bad\'); import os; #"',
        )
        rendered = mod.py_write_table(
            temporary=False,
            relation=rel,
            compiled_code="def model(dbt, session): return None",
            partitioned_by="ds",
            sorted_by='"id"',
            table_options="",
        )
        # Must parse cleanly as valid Python with no injected statements
        tree = ast.parse(rendered)
        func_names = [n.name for n in tree.body if isinstance(n, ast.FunctionDef)]
        assert func_names == ["model", "materialize"]
        assert "uuid.uuid4().hex" in rendered

    def test_snapshot_string_as_time_escapes_quotes(self):
        mod = self._load_macro_module()
        assert mod.duckdb__snapshot_string_as_time("2025-01-01'x") == "'2025-01-01''x'::timestamp"
