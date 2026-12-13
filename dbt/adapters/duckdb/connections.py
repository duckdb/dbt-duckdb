import atexit
import threading
from contextlib import contextmanager
from multiprocessing.context import SpawnContext
from typing import Any
from typing import Optional
from typing import Set
from typing import Tuple
from typing import Type

import dbt.adapters.exceptions
import dbt.exceptions
from . import environments
from dbt.adapters.contracts.connection import AdapterRequiredConfig
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.connection import Connection
from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.sql import SQLConnectionManager

logger = AdapterLogger("DuckDB")


class DuckDBConnectionManager(SQLConnectionManager):
    TYPE = "duckdb"
    _LOCK = threading.RLock()
    _ENV = None
    _LOGGED_MESSAGES: Set[str] = set()

    def __init__(self, config: AdapterRequiredConfig, mp_context: SpawnContext) -> None:
        super().__init__(config, mp_context)
        self.disable_transactions = config.credentials.disable_transactions  # type: ignore

    @classmethod
    def env(cls) -> environments.Environment:
        with cls._LOCK:
            if not cls._ENV:
                raise Exception("DuckDBConnectionManager environment requested before creation!")
            return cls._ENV

    @classmethod
    def open(cls, connection: Connection) -> Connection:
        if connection.state == ConnectionState.OPEN:
            logger.debug("Connection is already open, skipping open.")
            return connection

        credentials = cls.get_credentials(connection.credentials)
        with cls._LOCK:
            try:
                if not cls._ENV or cls._ENV.creds != credentials:
                    if cls._ENV is not None:
                        # Explicitly close the old environment's connection/duckdb instance
                        # before replacing it. This helps prevent the "Can't open a
                        # connection to same database file with a different configuration
                        # than existing connections" error that occurs when the recreated
                        # environment tries to create a duckdb with the same exact connection
                        # string but with different configurations, but is not strictly necessary.
                        # So if .close() errors out, log the error but let the environment creation proceed.
                        try:
                            cls._ENV.close()
                        except Exception as e:
                            logger.debug(
                                f"Ignoring error while closing previous DuckDB environment: {e}"
                            )
                    cls._ENV = environments.create(credentials)
                connection.handle = cls._ENV.handle()
                connection.state = ConnectionState.OPEN

            except RuntimeError as e:
                logger.debug("Got an error when attempting to connect to DuckDB: '{}'".format(e))
                connection.handle = None
                connection.state = ConnectionState.FAIL
                raise dbt.adapters.exceptions.FailedToConnectError(str(e))

            return connection

    @classmethod
    def close(cls, connection: Connection) -> Connection:
        # if the connection is in closed or init, there's nothing to do
        if connection.state in {ConnectionState.CLOSED, ConnectionState.INIT}:
            return connection

        connection = super(SQLConnectionManager, cls).close(connection)
        return connection

    @classmethod
    def warn_once(cls, msg: str):
        """Post a warning message once per dbt execution."""
        with cls._LOCK:
            if msg in cls._LOGGED_MESSAGES:
                return
            cls._LOGGED_MESSAGES.add(msg)
            logger.warning(msg)

    def cancel(self, connection: Connection):
        if self._ENV is not None:
            logger.debug(
                "cancelling query on connection {}. Details: {}".format(
                    connection.name, connection
                )
            )
            self._ENV.cancel(connection)
            logger.debug("query cancelled on connection {}".format(connection.name))

    @contextmanager
    def exception_handler(self, sql: str, connection_name="master"):
        try:
            yield
        except dbt.exceptions.DbtRuntimeError:
            raise
        except (RuntimeError, Exception) as e:
            logger.debug("duckdb error: {}".format(str(e)))
            logger.debug("Error running SQL: {}".format(sql))
            logger.debug("Rolling back transaction.")
            self.rollback_if_open()
            raise dbt.exceptions.DbtRuntimeError(str(e)) from e

    @classmethod
    def get_credentials(cls, credentials):
        return credentials

    @classmethod
    def get_response(cls, cursor) -> AdapterResponse:
        # DuckDB reports -1 when the count is unavailable. Do not fetch a row
        # to infer a count: dbt may need those results for SELECT or RETURNING.
        rows_affected = getattr(cursor, "rowcount", -1)
        if rows_affected is not None and rows_affected >= 0:
            return AdapterResponse(_message=f"OK {rows_affected}", rows_affected=rows_affected)
        return AdapterResponse(_message="OK")

    @classmethod
    def close_all_connections(cls):
        with cls._LOCK:
            if cls._ENV is not None:
                env = cls._ENV
                cls._ENV = None
                # Only close when no handles are open; closing with handles
                # open breaks them ("Connection already closed!").
                if getattr(env, "handle_count", 0) == 0:
                    try:
                        env.close()
                    except Exception as e:
                        logger.debug(f"Ignoring error while closing DuckDB environment: {e}")

    def cleanup_all(self) -> None:
        # dbt calls this at the end of every command, so checkpoint once
        # per invocation here, not when the last handle closes.
        try:
            super().cleanup_all()
        finally:
            env = DuckDBConnectionManager._ENV
            if env is not None:
                try:
                    env.checkpoint()
                except Exception as e:
                    logger.debug(f"Ignoring error while checkpointing DuckDB database: {e}")

    def add_query(
        self,
        sql: str,
        auto_begin: bool = True,
        bindings: Optional[Any] = None,
        abridge_sql_log: bool = False,
        retryable_exceptions: Tuple[Type[Exception], ...] = tuple(),
        retry_limit: int = 1,
    ) -> Tuple[Connection, Any]:
        # execute() and callers such as the seed macros all go through here
        if self.disable_transactions:
            auto_begin = False
        return super().add_query(
            sql, auto_begin, bindings, abridge_sql_log, retryable_exceptions, retry_limit
        )


atexit.register(DuckDBConnectionManager.close_all_connections)
