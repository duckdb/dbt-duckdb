import abc
import importlib.util
import os
import sys
import tempfile
import time
import traceback
from typing import Callable
from typing import Collection
from typing import Dict
from typing import List
from typing import Optional
from typing import TypeVar

import duckdb
from dbt_common.exceptions import DbtRuntimeError

from ..constants import DEFAULT_TEMP_SCHEMA_NAME
from ..credentials import DuckDBCredentials
from ..credentials import Extension
from ..extension_repositories import install_and_load_extension
from ..extension_repositories import register_extension_repositories
from ..plugins import BasePlugin
from ..utils import escape_sql_string
from ..utils import SourceConfig
from ..utils import TargetConfig
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.connection import Connection
from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("DuckDB")
_T = TypeVar("_T")

# ATTACH needs file access, and locking the configuration prevents further SETs.
_POST_ATTACH_SETTINGS = ("disabled_filesystems", "enable_external_access", "lock_configuration")


def _retry(
    fn: Callable[[], _T],
    attempts: int,
    retryable_exceptions: Collection[str],
    *,
    operation: str = "operation",
) -> _T:
    exc: Optional[Exception] = None
    for attempt in range(attempts):
        try:
            return fn()
        except Exception as e:
            exception_name = type(e).__name__
            if exception_name in retryable_exceptions:
                exc = e
                if attempt + 1 < attempts:
                    delay = 2**attempt
                    logger.debug(
                        f"Retrying {operation} after {exception_name} "
                        f"(attempt {attempt + 1}/{attempts}), sleeping {delay}s"
                    )
                    time.sleep(delay)
            else:
                logger.debug(f"Did not retry {operation} exception named '{exception_name}'")
                raise
    if exc is not None:
        raise exc
    raise RuntimeError(
        f"{operation} call failed, but no exceptions raised- this should be impossible"
    )


def _ensure_event_loop():
    """
    Ensures the current thread has an event loop defined, and creates one if necessary.
    """
    import asyncio

    try:
        # Check that the current thread has an event loop attached
        loop = asyncio.get_event_loop()
    except RuntimeError:
        # If the current thread doesn't have an event loop, create one
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)


class RetryableCursor:
    def __init__(self, cursor, retry_attempts: int, retryable_exceptions: List[str]):
        self._cursor = cursor
        self._retry_attempts = retry_attempts
        self._retryable_exceptions = retryable_exceptions

    def execute(self, sql: str, bindings=None):
        def _call():
            if bindings is None:
                self._cursor.execute(sql)
            else:
                self._cursor.execute(sql, bindings)

        _retry(_call, self._retry_attempts, self._retryable_exceptions, operation="execute")
        return self

    # forward along all non-execute() methods/attribute look-ups
    def __getattr__(self, name):
        return getattr(self._cursor, name)


class Environment(abc.ABC):
    """An Environment is an abstraction to describe *where* the code you execute in your dbt-duckdb project
    actually runs. This could be the local Python process that runs dbt (which is the default),
    MotherDuck, or even a Jupyter notebook kernel.
    """

    def __init__(self, creds: DuckDBCredentials):
        self._creds = creds

        # Add any module paths to the Python path for the environment
        if creds.module_paths:
            for path in creds.module_paths:
                if path not in sys.path:
                    sys.path.append(path)

    @property
    def creds(self) -> DuckDBCredentials:
        return self._creds

    @abc.abstractmethod
    def handle(self):
        pass

    @abc.abstractmethod
    def submit_python_job(self, handle, parsed_model: dict, compiled_code: str) -> AdapterResponse:
        pass

    @abc.abstractmethod
    def load_source(self, plugin_name: str, source_config: SourceConfig) -> str:
        pass

    @abc.abstractmethod
    def store_relation(self, plugin_name: str, target_config: TargetConfig) -> None:
        pass

    def checkpoint(self):
        """Flush the write-ahead log into the database file. No-op by default."""
        pass

    def close(self):
        pass

    @classmethod
    @abc.abstractmethod
    def is_cancelable(cls) -> bool:
        pass

    @classmethod
    @abc.abstractmethod
    def cancel(cls, connection: Connection):
        pass

    @classmethod
    def initialize_db(
        cls,
        creds: DuckDBCredentials,
        plugins: Optional[Dict[str, BasePlugin]] = None,
        applied_settings: Optional[List[str]] = None,
    ):
        # copy the config so creds.config is not accidentally modified.
        config = dict(creds.config_options or {})
        plugins = plugins or {}
        for plugin in plugins.values():
            plugin.update_connection_config(creds, config)

        if creds.retries:
            conn = _retry(
                lambda: duckdb.connect(creds.path, read_only=False, config=config),
                creds.retries.connect_attempts,
                creds.retries.retryable_exceptions,
                operation="connect",
            )
        else:
            conn = duckdb.connect(creds.path, read_only=False, config=config)

        # register any custom extension repositories before we install from them
        register_extension_repositories(conn, creds.extension_repositories or [])

        # install any extensions on the connection
        if creds.extensions is not None:
            for extension in creds.extensions:
                if isinstance(extension, str):
                    conn.install_extension(extension)
                    conn.load_extension(extension)
                elif isinstance(extension, dict):
                    try:
                        ext = Extension(**extension)
                    except Exception as e:
                        raise DbtRuntimeError(f"Failed to parse extension: {e}")
                    install_and_load_extension(conn, ext)

        # Create/update secrets on the database
        for sql in creds.secrets_sql():
            conn.execute(sql)

        # Attach any fsspec filesystems on the database
        if creds.filesystems:
            import fsspec

            for spec in creds.filesystems:
                curr = spec.copy()
                fsimpl = curr.pop("fs")
                fs = fsspec.filesystem(fsimpl, **curr)
                conn.register_filesystem(fs)

        # let the plugins do any configuration on the
        # connection that they need to do
        if plugins:
            for plugin in plugins.values():
                plugin.configure_connection(conn)

        # GLOBAL settings apply to the whole database, so set them once here;
        # DuckDB refuses a repeat SET temp_directory after a query has used it.
        settings = creds.settings or {}

        def apply_global(key: str) -> None:
            # a plain SET keeps some of these, such as TimeZone, on this connection
            cls._set(conn, key, settings[key], scope="GLOBAL ")
            # the caller skips these, and only these, on its cursors
            if applied_settings is not None:
                applied_settings.append(key)

        deferred = []
        for key in cls.global_setting_keys(conn, creds):
            if key.lower() in _POST_ATTACH_SETTINGS:
                deferred.append(key)
            else:
                apply_global(key)

        # attach any databases that we will be using
        if creds.attach:
            for attachment in creds.attach:
                conn.execute(attachment.to_sql())

        # Each incremental model targeting a catalog with remote temp staging
        # will try to create a temporary schema, usually the
        # DEFAULT_TEMP_SCHEMA_NAME, in its own transaction, which will result in all
        # except the first-run model to fail with a write-write conflict. By creating
        # the schema here, we make the CREATE SCHEMA statement in the incremental models
        # a no-op, which will prevent the write-write conflict. Read-only
        # attachments are skipped by remote_temp_schema_databases(); a
        # server-side read-only share (e.g. md:sample_data) cannot be detected
        # from the profile, so a failed CREATE SCHEMA only warns: models that
        # never write to that catalog should not fail connection setup.
        for database in creds.remote_temp_schema_databases():
            try:
                conn.execute(
                    'CREATE SCHEMA IF NOT EXISTS "{}"."{}"'.format(
                        database.replace('"', '""'), DEFAULT_TEMP_SCHEMA_NAME
                    )
                )
            except Exception as e:
                logger.warning(
                    f"Could not create temp schema {DEFAULT_TEMP_SCHEMA_NAME} in "
                    f"catalog {database}: {e}"
                )

        for key in sorted(deferred, key=lambda k: _POST_ATTACH_SETTINGS.index(k.lower())):
            apply_global(key)

        return conn

    @classmethod
    def global_setting_keys(cls, conn, creds: DuckDBCredentials) -> List[str]:
        """The keys of creds.settings that DuckDB scopes to the whole database."""
        if not creds.settings:
            return []
        scopes = dict(conn.execute("SELECT lower(name), scope FROM duckdb_settings()").fetchall())
        return [key for key in creds.settings if scopes.get(key.lower()) == "GLOBAL"]

    @staticmethod
    def _set(conn, key, value, scope=""):
        # Okay to set these as strings because DuckDB will cast them
        # to the correct type
        conn.execute(f"SET {scope}{key} = '{escape_sql_string(value)}'")

    @classmethod
    def initialize_cursor(
        cls,
        creds: DuckDBCredentials,
        cursor,
        plugins: Optional[Dict[str, BasePlugin]] = None,
        registered_df: dict = {},
        applied_settings: Collection[str] = (),
    ):
        # applied_settings are the keys initialize_db already set on the database
        for key, value in (creds.settings or {}).items():
            if key not in applied_settings:
                cls._set(cursor, key, value)

        # update cursor if something is lost in the copy
        # of the parent connection
        if plugins:
            for plugin in plugins.values():
                plugin.configure_cursor(cursor)
                cursor = plugin.modify_cursor(cursor)

        for df_name, df in registered_df.items():
            cursor.register(df_name, df)

        if creds.retries and creds.retries.query_attempts:
            cursor = RetryableCursor(
                cursor, creds.retries.query_attempts, creds.retries.retryable_exceptions
            )

        return cursor

    @classmethod
    def initialize_plugins(cls, creds: DuckDBCredentials) -> Dict[str, BasePlugin]:
        ret = {}
        base_config = creds.settings or {}
        for plugin_def in creds.plugins or []:
            config = base_config.copy()
            config.update(plugin_def.config or {})
            plugin = BasePlugin.create(
                plugin_def.module, config=config, alias=plugin_def.alias, credentials=creds
            )
            ret[plugin.name] = plugin
        return ret

    @classmethod
    def run_python_job(
        cls,
        con,
        load_df_function,
        identifier: str,
        compiled_code: str,
        creds: DuckDBCredentials,
        applied_settings: Collection[str] = (),
    ):
        mod_file = tempfile.NamedTemporaryFile(suffix=".py", delete=False)
        mod_file.write(compiled_code.lstrip().encode("utf-8"))
        mod_file.close()

        # Ensure that we have an event loop for async code to use since we may
        # be running inside of a thread that doesn't have one defined
        _ensure_event_loop()

        try:
            spec = importlib.util.spec_from_file_location(identifier, mod_file.name)
            if not spec:
                raise DbtRuntimeError(
                    "Failed to load python model as module: {}".format(identifier)
                )
            module = importlib.util.module_from_spec(spec)
            if spec.loader:
                spec.loader.exec_module(module)
            else:
                raise DbtRuntimeError(
                    "Python module spec is missing loader: {}".format(identifier)
                )

            # Do the actual work to run the code here
            dbt = module.dbtObj(load_df_function)
            df = module.model(dbt, con)
            if isinstance(df, duckdb.DuckDBPyRelation):
                # a duckdb relation might contain references to temporary tables
                # that cannot cross cursor boundaries
                module.materialize(df, con)
            else:
                # Create a separate read cursor to enable batched reads/writes
                cur = cls.initialize_cursor(creds, con.cursor(), applied_settings=applied_settings)
                module.materialize(df, cur)
        except Exception as err:
            raise DbtRuntimeError(
                f"Python model failed:\n{''.join(traceback.format_exception(err))}"
            )
        finally:
            os.unlink(mod_file.name)


def create(creds: DuckDBCredentials) -> Environment:
    """Create an Environment based on the credentials passed in."""

    if creds.is_motherduck:
        from .motherduck import MotherDuckEnvironment

        return MotherDuckEnvironment(creds)
    else:
        from .local import LocalEnvironment

        return LocalEnvironment(creds)
