from typing import Any
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

from dbt_common.exceptions import DbtRuntimeError
from duckdb import DuckDBPyConnection

from . import BasePlugin
from ..credentials import DuckDBCredentials
from ..utils import escape_sql_string
from ..utils import normalize_options
from ..utils import parse_bool_option
from ..utils import redact_url_or_dsn
from ..utils import validate_sql_identifier
from dbt.adapters.events.logging import AdapterLogger

PG_EXT = "postgres"


class Plugin(BasePlugin):
    logger = AdapterLogger("DuckDB_PostgresPlugin")

    def __init__(
        self,
        name: str,
        plugin_config: Dict[str, Any],
        credentials: Optional[DuckDBCredentials] = None,
    ):
        """
        Initialize the Plugin with a name and configuration.
        """
        super().__init__(name, plugin_config, credentials=credentials)

    def initialize(self, plugin_config: Dict[str, Any]):
        """
        Initialize the plugin with the provided configuration.
        """
        self._dsn: str = plugin_config["dsn"]
        if not self._dsn:
            self.logger.error(
                "Initialization failed: 'dsn' is a required argument for the postgres plugin!"
            )
            raise ValueError("'dsn' is a required argument for the postgres plugin!")

        self._pg_schema: Optional[str] = plugin_config.get("pg_schema")  # Can be None
        self._duckdb_alias: str = plugin_config.get("duckdb_alias", "postgres_db")
        self._read_only: bool = parse_bool_option(
            plugin_config.get("read_only", False), option_name="read_only"
        )
        self._secret: Optional[str] = plugin_config.get("secret")
        self._attach_options: Dict[str, Any] = plugin_config.get(
            "attach_options", {}
        )  # Additional ATTACH options
        self._settings: Dict[str, Any] = plugin_config.get(
            "settings", {}
        )  # Extension settings via SET commands

        self.logger.info(
            "PostgreSQL plugin initialized with dsn='%s', pg_schema='%s', "
            "duckdb_alias='%s', read_only=%s, secret='%s'",
            redact_url_or_dsn(self._dsn),
            self._pg_schema,
            self._duckdb_alias,
            self._read_only,
            self._secret,
        )

    def configure_connection(self, conn: DuckDBPyConnection):
        """
        Configure the DuckDB connection to attach the PostgreSQL database.
        """
        self.logger.debug("Configuring DuckDB connection for PostgreSQL plugin.")

        conn.install_extension(PG_EXT)
        conn.load_extension(PG_EXT)
        self.logger.info("PostgreSQL extension installed and loaded.")

        # Set any extension settings provided
        self._set_extension_settings(conn)

        # Build and execute the ATTACH command
        attach_stmt = self._build_attach_statement()
        self.logger.debug("Executing ATTACH statement for alias '%s'", self._duckdb_alias)
        try:
            conn.execute(attach_stmt)
            self.logger.info(
                "Successfully attached PostgreSQL database as '%s' (DSN: %s)",
                self._duckdb_alias,
                redact_url_or_dsn(self._dsn),
            )
        except Exception as e:
            msg = str(e)
            redacted_msg = redact_url_or_dsn(msg)
            self.logger.error("Failed to attach PostgreSQL database: %s", redacted_msg)
            if redacted_msg != msg:
                try:
                    new_exc: Exception = type(e)(redacted_msg)
                except Exception:
                    new_exc = DbtRuntimeError(redacted_msg)
                raise new_exc from None
            raise

    def _set_extension_settings(self, conn: DuckDBPyConnection):
        """
        Set extension settings via SET commands.
        """
        for setting, value in self._settings.items():
            validate_sql_identifier(setting, context="postgres setting")
            # Quote string values
            if isinstance(value, str):
                value = f"'{escape_sql_string(value)}'"
            elif isinstance(value, bool):
                value = "true" if value else "false"
            set_stmt = f"SET {setting} = {value};"
            self.logger.debug("Setting extension option: %s", setting)
            try:
                conn.execute(set_stmt)
            except Exception as e:
                self.logger.error("Failed to set option %s: %s", setting, e)
                raise

    def _build_attach_statement(self) -> str:
        """
        Build the ATTACH statement for connecting to the PostgreSQL database.
        """
        attach_options_lower = normalize_options(
            self._attach_options, context="postgres attach option"
        )
        conflicts = []
        if "type" in attach_options_lower:
            conflicts.append("type")
        if self._pg_schema and "schema" in attach_options_lower:
            conflicts.append("schema")
        if self._secret and "secret" in attach_options_lower:
            conflicts.append("secret")
        if self._read_only and "read_only" in attach_options_lower:
            conflicts.append("read_only")
        if conflicts:
            raise DbtRuntimeError(
                f"Postgres attach option(s) {conflicts} specified in both plugin config and "
                "attach_options. Please specify each option in only one location."
            )

        attach_options: List[Tuple[str, Optional[str]]] = [("TYPE", "POSTGRES")]

        if self._pg_schema:
            attach_options.append(("SCHEMA", f"'{escape_sql_string(self._pg_schema)}'"))

        if self._secret:
            attach_options.append(("SECRET", f"'{escape_sql_string(self._secret)}'"))

        # Additional attach options
        for k, v in attach_options_lower.items():
            if v is None:
                continue
            validate_sql_identifier(k, context="postgres attach option")
            if k == "read_only":
                if parse_bool_option(v, option_name="read_only"):
                    attach_options.append(("READ_ONLY", None))
                continue
            if isinstance(v, bool):
                v = "true" if v else "false"
            elif isinstance(v, str):
                v = f"'{escape_sql_string(v)}'"
            attach_options.append((k.upper(), v))

        if self._read_only:
            attach_options.append(("READ_ONLY", None))  # No value assigned

        # Convert options to string
        attach_options_str = ", ".join(
            f"{k} {v}" if v is not None else k for k, v in attach_options
        )

        alias = validate_sql_identifier(self._duckdb_alias, context="postgres duckdb_alias")
        dsn = escape_sql_string(self._dsn)
        attach_stmt = f"ATTACH '{dsn}' AS {alias} ({attach_options_str});"
        return attach_stmt
