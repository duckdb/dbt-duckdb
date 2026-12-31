import importlib
import inspect

import duckdb
import pytest

from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments import Environment
from dbt.adapters.duckdb.plugins import BasePlugin


def _import_plugin(module: str):
    try:
        return importlib.import_module(f"dbt.adapters.duckdb.plugins.{module}")
    except ImportError as e:
        pytest.skip(f"optional dependency unavailable for {module}: {e}")


@pytest.mark.parametrize("module", sorted(BasePlugin._BUILTIN))
def test_plugin_init_accepts_create_keywords(module):
    # BasePlugin.create calls mod.Plugin(name=..., plugin_config=..., credentials=...)
    plugin = _import_plugin(module)
    params = set(inspect.signature(plugin.Plugin.__init__).parameters)
    assert {"name", "plugin_config", "credentials"} <= params


class TestPostgresPlugin:
    def test_create_forwards_credentials(self, mocker):
        credentials = mocker.Mock()
        dsn = "postgresql://user:password@localhost:5432/mydb"

        plugin = BasePlugin.create(
            "postgres",
            config={"dsn": dsn},
            credentials=credentials,
        )

        assert plugin.name == "postgres"
        assert plugin._dsn == dsn
        assert plugin.creds is credentials

    def test_create_without_credentials(self):
        plugin = BasePlugin.create("postgres", config={"dsn": "postgresql://user@localhost/db"})

        assert plugin.creds is None

    def test_attach_statement_escapes_quoted_dsn_values(self):
        # libpq keyword/value DSNs single-quote values that contain spaces
        dsn = "host=localhost dbname=mydb options='-c search_path=analytics'"
        plugin = BasePlugin.create(
            "postgres",
            config={
                "dsn": dsn,
                "pg_schema": "o'brien",
                "secret": "pg's_secret",
                "attach_options": {"extra": "it's"},
            },
        )

        stmt = plugin._build_attach_statement()

        assert stmt.startswith(f"ATTACH '{dsn.replace(chr(39), chr(39) * 2)}' AS postgres_db")
        assert "SCHEMA 'o''brien'" in stmt
        assert "SECRET 'pg''s_secret'" in stmt
        assert "EXTRA 'it''s'" in stmt
        # the statement must parse, and the DSN literal must round-trip unchanged
        assert len(duckdb.extract_statements(stmt)) == 1
        literal = stmt[len("ATTACH ") : stmt.index(" AS postgres_db")]
        assert duckdb.sql(f"SELECT {literal}").fetchall()[0][0] == dsn

    def test_extension_setting_escapes_quotes(self, mocker):
        plugin = BasePlugin.create(
            "postgres",
            config={"dsn": "dbname=mydb", "settings": {"pg_application_name": "dbt's run"}},
        )
        conn = mocker.Mock()

        plugin._set_extension_settings(conn)

        conn.execute.assert_called_once_with("SET pg_application_name = 'dbt''s run';")

    def test_attach_options_case_insensitive_and_conflict_checks(self):
        from dbt_common.exceptions import DbtRuntimeError

        plugin = BasePlugin.create(
            "postgres",
            config={
                "dsn": "dbname=mydb",
                "attach_options": {"READ_ONLY": True, "Ignored": None},
            },
        )
        stmt = plugin._build_attach_statement()
        assert stmt == "ATTACH 'dbname=mydb' AS postgres_db (TYPE POSTGRES, READ_ONLY);"

        plugin_rw = BasePlugin.create(
            "postgres",
            config={"dsn": "dbname=mydb", "attach_options": {"READ_ONLY": "false"}},
        )
        assert plugin_rw._build_attach_statement() == (
            "ATTACH 'dbname=mydb' AS postgres_db (TYPE POSTGRES);"
        )

        plugin_ro_str = BasePlugin.create(
            "postgres",
            config={"dsn": "dbname=mydb", "attach_options": {"READ_ONLY": "true"}},
        )
        assert plugin_ro_str._build_attach_statement() == (
            "ATTACH 'dbname=mydb' AS postgres_db (TYPE POSTGRES, READ_ONLY);"
        )

        plugin_top_rw = BasePlugin.create(
            "postgres",
            config={"dsn": "dbname=mydb", "read_only": "false"},
        )
        assert plugin_top_rw._build_attach_statement() == (
            "ATTACH 'dbname=mydb' AS postgres_db (TYPE POSTGRES);"
        )

        plugin_top_ro = BasePlugin.create(
            "postgres",
            config={"dsn": "dbname=mydb", "read_only": "true"},
        )
        assert plugin_top_ro._build_attach_statement() == (
            "ATTACH 'dbname=mydb' AS postgres_db (TYPE POSTGRES, READ_ONLY);"
        )

        for bad_config in (
            {"dsn": "dbname=mydb", "attach_options": {"TYPE": "postgres"}},
            {"dsn": "dbname=mydb", "pg_schema": "public", "attach_options": {"SCHEMA": "other"}},
            {"dsn": "dbname=mydb", "secret": "s1", "attach_options": {"Secret": "s2"}},
            {"dsn": "dbname=mydb", "read_only": True, "attach_options": {"READ_ONLY": True}},
            {"dsn": "dbname=mydb", "attach_options": {"extra": "a", "EXTRA": "b"}},
        ):
            plugin = BasePlugin.create("postgres", config=bad_config)
            with pytest.raises(DbtRuntimeError):
                plugin._build_attach_statement()


class RewritingCursor:
    def __init__(self, cursor):
        self._cursor = cursor

    def execute(self, sql, bindings=None):
        return self._cursor.execute(sql.replace("41", "42"), bindings)

    def __getattr__(self, name):
        return getattr(self._cursor, name)


class RewritingPlugin(BasePlugin):
    def modify_cursor(self, cursor):
        return RewritingCursor(cursor)


class TestModifyCursor:
    def test_default_returns_same_cursor(self):
        plugin = BasePlugin("base", {})
        cursor = object()

        assert plugin.modify_cursor(cursor) is cursor

    def test_initialize_cursor_uses_modified_cursor(self):
        creds = DuckDBCredentials()
        plugins = {"rewrite": RewritingPlugin("rewrite", {})}
        conn = duckdb.connect()

        cursor = Environment.initialize_cursor(creds, conn.cursor(), plugins)

        assert cursor.execute("SELECT 41").fetchall() == [(42,)]
        conn.close()


class TestPdUtilsCsvOptions:
    def test_csv_read_kwargs_forwards_escape_and_false_header_variants(self, mocker):
        from dbt.adapters.duckdb.column import DuckDBColumn
        from dbt.adapters.duckdb.plugins import pd_utils
        from dbt.adapters.duckdb.utils import TargetConfig
        from dbt.adapters.duckdb.utils import TargetLocation

        target = TargetConfig(
            relation=mocker.Mock(identifier="t"),
            column_list=[
                DuckDBColumn(column="zip", dtype="STRING"),
                DuckDBColumn(column="n", dtype="INTEGER"),
            ],
            config={
                "options": {
                    "HEADER": "'no'",
                    "escape": "'\\'",
                    "quote": "'\"'",
                    "null": "'NA'",
                }
            },
            location=TargetLocation(path="t.csv", format="csv"),
        )
        kwargs = pd_utils._csv_read_kwargs(target)
        assert kwargs["dtype"] == {"zip": str}
        assert kwargs["header"] is None
        assert kwargs["names"] == ["zip", "n"]
        assert kwargs["escapechar"] == "\\"
        assert kwargs["quotechar"] == '"'
        assert kwargs["na_values"] == {"zip": ["NA"], "n": ["", "nan", "-nan", "NA"]}

    def test_csv_keeps_strings_that_pandas_reads_as_missing(self, mocker, tmp_path):
        from dbt.adapters.duckdb.column import DuckDBColumn
        from dbt.adapters.duckdb.plugins import pd_utils
        from dbt.adapters.duckdb.utils import TargetConfig
        from dbt.adapters.duckdb.utils import TargetLocation

        csv_path = tmp_path / "na_strings.csv"
        csv_path.write_text("code,amount\nNA,1.5\nNone,nan\nnull,\n", encoding="utf-8")
        target = TargetConfig(
            relation=mocker.Mock(identifier="na_strings"),
            column_list=[
                DuckDBColumn(column="code", dtype="VARCHAR"),
                DuckDBColumn(column="amount", dtype="DOUBLE"),
            ],
            config={},
            location=TargetLocation(path=str(csv_path), format="csv"),
        )

        df = pd_utils.target_to_df(target)
        assert df["code"].tolist() == ["NA", "None", "null"]
        assert df["amount"].dtype == "float64"
        assert df["amount"].isna().tolist() == [False, True, True]

    @pytest.mark.parametrize(
        "options,copy_options,expected_quotechar,expected_escapechar",
        [
            pytest.param(
                {"escape": '"'},
                "ESCAPE '\"'",
                None,
                None,
                id="explicit-default-escape",
            ),
            pytest.param(
                {"escape": "'\"'"},
                "ESCAPE '\"'",
                None,
                None,
                id="explicit-default-escape-sql-literal",
            ),
            pytest.param(
                {"quote": "'", "escape": "'"},
                "QUOTE '''', ESCAPE ''''",
                "'",
                None,
                id="matching-custom-quote-and-escape",
            ),
            pytest.param(
                {"quote": "''''", "escape": "''''"},
                "QUOTE '''', ESCAPE ''''",
                "'",
                None,
                id="matching-custom-quote-and-escape-sql-literal",
            ),
            pytest.param(
                {"quote": "'\"'", "escape": "'\\'"},
                "QUOTE '\"', ESCAPE '\\'",
                '"',
                "\\",
                id="distinct-default-quote-and-backslash-escape",
            ),
            pytest.param(
                {"quote": "'", "escape": "\\"},
                "QUOTE '''', ESCAPE '\\'",
                "'",
                "\\",
                id="distinct-custom-quote-and-backslash-escape",
            ),
        ],
    )
    def test_csv_escape_round_trip(
        self,
        mocker,
        tmp_path,
        options,
        copy_options,
        expected_quotechar,
        expected_escapechar,
    ):
        from dbt.adapters.duckdb.column import DuckDBColumn
        from dbt.adapters.duckdb.plugins import pd_utils
        from dbt.adapters.duckdb.utils import TargetConfig
        from dbt.adapters.duckdb.utils import TargetLocation

        csv_path = tmp_path / "round_trip.csv"
        expected_rows = [
            (1, "a,b"),
            (2, 'say "hi", ok'),
            (3, "it's, fine"),
            (4, "plain"),
        ]

        conn = duckdb.connect()
        try:
            escaped_path = str(csv_path).replace("'", "''")
            conn.execute(
                f"""
                COPY (
                    SELECT 1 AS id, 'a,b' AS val
                    UNION ALL SELECT 2, 'say "hi", ok'
                    UNION ALL SELECT 3, 'it''s, fine'
                    UNION ALL SELECT 4, 'plain'
                ) TO '{escaped_path}' (FORMAT CSV, HEADER true, {copy_options})
                """
            )
        finally:
            conn.close()

        target = TargetConfig(
            relation=mocker.Mock(identifier="round_trip"),
            column_list=[
                DuckDBColumn(column="id", dtype="INTEGER"),
                DuckDBColumn(column="val", dtype="VARCHAR"),
            ],
            config={"options": options},
            location=TargetLocation(path=str(csv_path), format="csv"),
        )

        kwargs = pd_utils._csv_read_kwargs(target)
        assert kwargs.get("quotechar") == expected_quotechar
        assert kwargs.get("escapechar") == expected_escapechar

        df = pd_utils.target_to_df(target)
        assert list(zip(df["id"], df["val"])) == expected_rows
