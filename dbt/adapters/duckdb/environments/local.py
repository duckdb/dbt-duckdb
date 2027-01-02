import contextlib
import dataclasses
import threading
from collections import defaultdict
from typing import DefaultDict
from typing import List

from dbt_common.exceptions import DbtRuntimeError

from . import Environment
from .. import credentials
from .. import utils
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.connection import Connection
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("DuckDB")


class DuckDBCursorWrapper:
    def __init__(self, cursor):
        self._cursor = cursor

    # forward along all non-execute() methods/attribute look-ups
    def __getattr__(self, name):
        return getattr(self._cursor, name)

    def execute(self, sql, bindings=None):
        try:
            if bindings is None:
                return self._cursor.execute(sql)
            else:
                return self._cursor.execute(sql, bindings)
        except RuntimeError as e:
            # Preserve original error with full context including potential transaction state info
            raise DbtRuntimeError(str(e)) from e


class DuckDBConnectionWrapper:
    def __init__(self, cursor, env):
        self._cursor = DuckDBCursorWrapper(cursor)
        self._env = env

    def close(self):
        self._cursor.close()
        self._env.notify_closed()

    def cursor(self):
        return self._cursor

    def rollback(self):
        return self._cursor.rollback()


class LocalEnvironment(Environment):
    def __init__(self, credentials: credentials.DuckDBCredentials):
        # Set the conn attribute to None so it always exists even if
        # DB initialization fails
        super().__init__(credentials)
        self.conn = None
        self._global_settings: List[str] = []
        self._plugins = self.initialize_plugins(credentials)
        self.handle_count = 0
        self.lock = threading.RLock()
        # One lock per plugin source, keyed by its table name; look them up under self.lock
        self._source_locks: DefaultDict[str, threading.Lock] = defaultdict(threading.Lock)
        self._keep_open = (
            credentials.keep_open or credentials.path == ":memory:" or credentials.is_motherduck
        )
        self._REGISTERED_DF: dict = {}

    def checkpoint(self):
        """Flush the WAL into the database file.

        Only for a native DuckDB file: skipped for DuckLake catalogs and
        MotherDuck, where a checkpoint would do the wrong thing. Best
        effort; errors are logged and ignored.
        """
        if self.conn is None:
            return
        if not self._is_native_file_database():
            return
        try:
            self.conn.execute("CHECKPOINT")
        except Exception as e:
            logger.debug(f"Ignoring error while checkpointing DuckDB database: {e}")

    def _is_native_file_database(self):
        """True when the current database is a native DuckDB file with a path."""
        if self.conn is None:
            return False
        try:
            rows = self.conn.execute(
                "SELECT type, path FROM duckdb_databases() "
                "WHERE database_name = current_database()"
            ).fetchall()
        except Exception as e:
            logger.debug(f"Ignoring error while checking database type: {e}")
            return False
        row = rows[0] if rows else None
        if not row or len(row) != 2:
            return False
        db_type, path = row
        return db_type == "duckdb" and path is not None

    def notify_closed(self):
        with self.lock:
            self.handle_count -= 1
            if self.handle_count == 0 and not self._keep_open:
                self.close()

    @classmethod
    def is_cancelable(cls):
        return True

    @classmethod
    def cancel(cls, connection: Connection):
        connection.handle.cursor().interrupt()

    def handle(self):
        # Extensions and GLOBAL settings are set up once per database, the rest per cursor
        with self.lock:
            if self.conn is None:
                self._global_settings = []
                self.conn = self.initialize_db(self.creds, self._plugins, self._global_settings)
            self.handle_count += 1

        cursor = self.initialize_cursor(
            self.creds,
            self.conn.cursor(),
            self._plugins,
            self._REGISTERED_DF,
            self._global_settings,
        )
        return DuckDBConnectionWrapper(cursor, self)

    def submit_python_job(self, handle, parsed_model: dict, compiled_code: str) -> AdapterResponse:
        con = handle.cursor()

        def ldf(table_name):
            return con.query(f"select * from {table_name}")

        self.run_python_job(
            con, ldf, parsed_model["alias"], compiled_code, self.creds, self._global_settings
        )
        return AdapterResponse(_message="OK")

    def load_source(self, plugin_name: str, source_config: utils.SourceConfig):
        if plugin_name not in self._plugins:
            raise Exception(
                f"Plugin {plugin_name} not found; known plugins are: "
                + ",".join(self._plugins.keys())
            )
        plugin = self._plugins[plugin_name]
        handle = self.handle()
        cursor = handle.cursor()

        if source_config.schema:
            # With threads > 1, dbt loads several sources at once, each on its own
            # cursor. Two cursors creating the same schema concurrently make DuckDB
            # fail one of them with "Catalog write-write conflict on create", so the
            # schema is created under the environment lock (#691).
            with self.lock:
                cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {source_config.schema}")

        save_mode = source_config.get("save_mode", "overwrite")
        if save_mode in ("ignore", "error_if_exists"):
            params = [source_config.schema, source_config.identifier]
            q = """SELECT COUNT(1)
                FROM system.information_schema.tables
                WHERE table_schema = ?
                AND table_name = ?
                """
            if source_config.database:
                q += "AND table_catalog = ?"
                params.append(source_config.database)
            # fetchall() drains the result; DuckDB 2.0 rejects register() on a cursor
            # whose result was only partially fetched.
            if cursor.execute(q, params).fetchall()[0][0]:
                if save_mode == "error_if_exists":
                    raise Exception(f"Source {source_config.table_name()} already exists!")
                else:
                    # Nothing to do (we ignore the existing table)
                    return
        df = plugin.load(source_config)
        assert df is not None

        materialization = source_config.meta.get(
            "materialization", plugin.default_materialization()
        )
        source_table_name = source_config.table_name()
        df_name = source_table_name.replace(".", "_") + "_df"

        cursor.register(df_name, df)

        if materialization == "view":
            # save to df instance to register on each cursor creation
            self._REGISTERED_DF[df_name] = df

        # Each model that reads a source loads it, so with threads > 1 two cursors can
        # replace the same table or view at once, and DuckDB fails one of them with a
        # catalog write-write conflict. Other sources are still written in parallel.
        with self.lock:
            source_lock = self._source_locks[source_table_name]
        with source_lock:
            cursor.execute(
                f"CREATE OR REPLACE {materialization} {source_table_name} AS SELECT * FROM {df_name}"
            )

        cursor.close()
        handle.close()

    @contextlib.contextmanager
    def _open_cursor(self):
        handle = self.handle()
        try:
            yield handle.cursor()
        finally:
            handle.close()

    def store_relation(self, plugin_name: str, target_config: utils.TargetConfig) -> None:
        if plugin_name not in self._plugins:
            if plugin_name.startswith("glue|"):
                from ..plugins import glue

                _, glue_db = plugin_name.split("|")
                config = (self.creds.settings or {}).copy()
                config["glue_database"] = glue_db
                self._plugins[plugin_name] = glue.Plugin(
                    name=plugin_name, plugin_config=config, credentials=self.creds
                )
            else:
                raise Exception(
                    f"Plugin {plugin_name} not found; known plugins are: "
                    + ",".join(self._plugins.keys())
                )
        plugin = self._plugins[plugin_name]
        plugin.store(dataclasses.replace(target_config, _cursor_factory=self._open_cursor))

    def close(self):
        if self.conn:
            # Flush the WAL before releasing the connection.
            self.checkpoint()
            self.conn.close()
            self.conn = None

    def __del__(self):
        self.close()
