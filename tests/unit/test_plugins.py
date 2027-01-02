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


def test_initialize_cursor_while_another_source_is_added():
    registered_df = {"a_df": object()}

    class Cursor:
        registered = []

        def register(self, name, df):
            self.registered.append(name)
            # What another thread does when it loads a source as a view
            registered_df["b_df"] = object()

    cursor = Environment.initialize_cursor(
        DuckDBCredentials(), Cursor(), registered_df=registered_df
    )

    assert cursor.registered == ["a_df"]


class TestPdUtilsTargetToDf:
    def test_reads_relation_from_duckdb_with_exact_types(self, mocker):
        import contextlib

        import pandas as pd

        from dbt.adapters.duckdb.plugins import pd_utils
        from dbt.adapters.duckdb.utils import TargetConfig

        conn = duckdb.connect()
        try:
            conn.execute(
                """
                CREATE VIEW sample_view AS
                SELECT 1::BIGINT AS id, 9007199254740993::BIGINT AS big, '00501'::VARCHAR AS zip
                UNION ALL
                SELECT 2::BIGINT, NULL, '10001'
                """
            )

            @contextlib.contextmanager
            def open_cursor():
                cursor = conn.cursor()
                try:
                    yield cursor
                finally:
                    cursor.close()

            relation = mocker.Mock()
            relation.__str__ = lambda self: "sample_view"
            target = TargetConfig(
                relation=relation,
                column_list=[],
                config={},
                _cursor_factory=open_cursor,
            )

            df = pd_utils.target_to_df(target)
            assert list(df.columns) == ["id", "big", "zip"]
            assert df["big"].iloc[0] == 9007199254740993
            assert pd.isna(df["big"].iloc[1])
            assert list(df["zip"]) == ["00501", "10001"]
        finally:
            conn.close()

    def test_fallback_without_cursor_factory_reads_file(self, mocker, tmp_path):
        from dbt.adapters.duckdb.plugins import pd_utils
        from dbt.adapters.duckdb.utils import TargetConfig
        from dbt.adapters.duckdb.utils import TargetLocation

        csv_path = tmp_path / "plain.csv"
        csv_path.write_text("id,val\n1,a\n2,b\n")

        target = TargetConfig(
            relation=mocker.Mock(identifier="plain"),
            column_list=[],
            config={},
            location=TargetLocation(path=str(csv_path), format="csv"),
        )
        df = pd_utils.target_to_df(target)
        assert list(zip(df["id"], df["val"])) == [(1, "a"), (2, "b")]
