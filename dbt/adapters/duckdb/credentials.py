import os
import re
from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Dict
from typing import List
from typing import NamedTuple
from typing import Optional
from typing import Union
from urllib.parse import urlparse

from dbt_common.dataclass_schema import dbtClassMixin
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.connection import Credentials
from dbt.adapters.duckdb.secrets import DEFAULT_SECRET_PREFIX
from dbt.adapters.duckdb.secrets import Secret
from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import normalize_options
from dbt.adapters.duckdb.utils import parse_bool_option

MOTHERDUCK_SCHEMES = {"md", "motherduck"}

# Attachment types whose catalog is stored by DuckDB itself. When such an attachment
# has no alias, DuckDB registers it under the name derived from its path, so the
# profile's `database` may refer to it by that name. For other types (postgres,
# sqlite, ...) the path is a DSN or a foreign file and the registered name is not
# reliably path-derived, so those attachments must be aliased to be targeted.
DUCKDB_BACKED_ATTACHMENT_TYPES = {"duckdb", "ducklake"}


@dataclass
class CatalogCapabilities(dbtClassMixin):
    """Per-catalog capability overrides; None leaves the catalog-type default in place."""

    # Whether tables can be renamed into place during a rebuild (ALTER ... RENAME TO)
    supports_rename: Optional[bool] = None

    # Whether DROP ... CASCADE is accepted
    supports_drop_cascade: Optional[bool] = None

    # Whether DDL can run inside explicit BEGIN/COMMIT transactions
    supports_transactions: Optional[bool] = None

    # Whether foreign key constraints are supported
    supports_foreign_keys: Optional[bool] = None

    # Whether indexes must be dropped and recreated around ALTER TABLE column changes
    rebuild_indexes_on_alter: Optional[bool] = None

    # Whether CREATE TABLE accepts a native PARTITIONED BY clause
    native_partitioned_by: Optional[bool] = None

    # Whether incremental staging uses a temporary schema inside the catalog
    # instead of a local temporary table (remote catalogs that enforce
    # single-catalog writes, e.g. MotherDuck)
    uses_remote_temp_schema: Optional[bool] = None


def _merge_catalog_capabilities(
    base: CatalogCapabilities, override: CatalogCapabilities
) -> CatalogCapabilities:
    """Overlay the capabilities set on `override` onto `base`."""
    return CatalogCapabilities(
        supports_rename=(
            override.supports_rename
            if override.supports_rename is not None
            else base.supports_rename
        ),
        supports_drop_cascade=(
            override.supports_drop_cascade
            if override.supports_drop_cascade is not None
            else base.supports_drop_cascade
        ),
        supports_transactions=(
            override.supports_transactions
            if override.supports_transactions is not None
            else base.supports_transactions
        ),
        supports_foreign_keys=(
            override.supports_foreign_keys
            if override.supports_foreign_keys is not None
            else base.supports_foreign_keys
        ),
        rebuild_indexes_on_alter=(
            override.rebuild_indexes_on_alter
            if override.rebuild_indexes_on_alter is not None
            else base.rebuild_indexes_on_alter
        ),
        native_partitioned_by=(
            override.native_partitioned_by
            if override.native_partitioned_by is not None
            else base.native_partitioned_by
        ),
        uses_remote_temp_schema=(
            override.uses_remote_temp_schema
            if override.uses_remote_temp_schema is not None
            else base.uses_remote_temp_schema
        ),
    )


class _DuckLakeMetadataInfo(NamedTuple):
    """Per-DuckLake-catalog metadata options extracted from the profile."""

    metadata_catalog: Optional[str] = None
    metadata_schema: Optional[str] = None
    time_travel: bool = False


class ResolvedCatalogCapabilities(NamedTuple):
    """Catalog capabilities with every value resolved to a boolean."""

    supports_rename: bool
    supports_drop_cascade: bool
    supports_transactions: bool
    supports_foreign_keys: bool
    rebuild_indexes_on_alter: bool
    native_partitioned_by: bool
    uses_remote_temp_schema: bool


# Capability defaults by catalog kind; profile `capabilities` override these per
# catalog. Kinds not listed here, and unknown catalogs, use DEFAULT_CATALOG_CAPABILITIES.
DEFAULT_CATALOG_CAPABILITIES = ResolvedCatalogCapabilities(
    supports_rename=True,
    supports_drop_cascade=True,
    supports_transactions=True,
    supports_foreign_keys=False,
    rebuild_indexes_on_alter=False,
    native_partitioned_by=False,
    uses_remote_temp_schema=False,
)
_DUCKDB_NATIVE_CAPABILITIES = ResolvedCatalogCapabilities(
    supports_rename=True,
    supports_drop_cascade=True,
    supports_transactions=True,
    supports_foreign_keys=True,
    rebuild_indexes_on_alter=True,
    native_partitioned_by=False,
    uses_remote_temp_schema=False,
)
CATALOG_CAPABILITY_DEFAULTS: Dict[Optional[str], ResolvedCatalogCapabilities] = {
    "duckdb": _DUCKDB_NATIVE_CAPABILITIES,
    # MotherDuck cannot stage incrementals through a local temporary table:
    # writes into a MotherDuck catalog cannot read from one.
    "motherduck": _DUCKDB_NATIVE_CAPABILITIES._replace(uses_remote_temp_schema=True),
    # DuckLake tables are rebuilt in place (renamed tables keep intermediate
    # physical paths) and DuckLake rejects DROP ... CASCADE.
    "ducklake": ResolvedCatalogCapabilities(
        supports_rename=False,
        supports_drop_cascade=False,
        supports_transactions=True,
        supports_foreign_keys=False,
        rebuild_indexes_on_alter=False,
        native_partitioned_by=False,
        uses_remote_temp_schema=False,
    ),
    # DuckDB's Iceberg extension cannot rename views, rejects DROP ... CASCADE,
    # and cannot drop and re-create a table, or rename one it changed, in one transaction.
    "iceberg": DEFAULT_CATALOG_CAPABILITIES._replace(
        supports_rename=False,
        supports_drop_cascade=False,
        supports_transactions=False,
    ),
    # Athena's DuckDB engine (Glue/Iceberg) cannot rename tables or views,
    # rejects DROP ... CASCADE on Iceberg tables, runs DDL in autocommit,
    # supports native PARTITIONED BY, and stages incrementals remotely.
    "athena": ResolvedCatalogCapabilities(
        supports_rename=False,
        supports_drop_cascade=False,
        supports_transactions=False,
        supports_foreign_keys=False,
        rebuild_indexes_on_alter=False,
        native_partitioned_by=True,
        uses_remote_temp_schema=True,
    ),
    # Quack cannot run DELETE, UPDATE, or MERGE on a remote table against a
    # local temporary table, so incrementals and snapshots stage in dbt_temp.
    "quack": DEFAULT_CATALOG_CAPABILITIES._replace(uses_remote_temp_schema=True),
}


def resolve_catalog_capabilities(
    catalog_kind: Optional[str],
    configured: Optional[CatalogCapabilities] = None,
) -> ResolvedCatalogCapabilities:
    """Resolve effective capabilities for a catalog kind with optional profile overrides."""
    defaults = CATALOG_CAPABILITY_DEFAULTS.get(catalog_kind, DEFAULT_CATALOG_CAPABILITIES)
    if configured is None:
        return defaults
    return ResolvedCatalogCapabilities(
        supports_rename=(
            configured.supports_rename
            if configured.supports_rename is not None
            else defaults.supports_rename
        ),
        supports_drop_cascade=(
            configured.supports_drop_cascade
            if configured.supports_drop_cascade is not None
            else defaults.supports_drop_cascade
        ),
        supports_transactions=(
            configured.supports_transactions
            if configured.supports_transactions is not None
            else defaults.supports_transactions
        ),
        supports_foreign_keys=(
            configured.supports_foreign_keys
            if configured.supports_foreign_keys is not None
            else defaults.supports_foreign_keys
        ),
        rebuild_indexes_on_alter=(
            configured.rebuild_indexes_on_alter
            if configured.rebuild_indexes_on_alter is not None
            else defaults.rebuild_indexes_on_alter
        ),
        native_partitioned_by=(
            configured.native_partitioned_by
            if configured.native_partitioned_by is not None
            else defaults.native_partitioned_by
        ),
        uses_remote_temp_schema=(
            configured.uses_remote_temp_schema
            if configured.uses_remote_temp_schema is not None
            else defaults.uses_remote_temp_schema
        ),
    )


@dataclass
class Attachment(dbtClassMixin):
    # The path to the database to be attached (may be a URL)
    path: str

    # The type of the attached database (defaults to duckdb, but may be supported by an extension)
    type: Optional[str] = None

    # An optional alias for the attached database
    alias: Optional[str] = None

    # An optional reference to a secret name from the secret manager
    secret: Optional[str] = None

    # Whether the attached database is read-only or read/write
    read_only: bool = False

    # Arbitrary key-value pairs for additional ATTACH options
    options: Optional[Dict[str, Any]] = None

    # An optional flag to indicate whether the database is a ducklake database,
    # so that the adapter can generate queries that work for ducklake.
    # This is not always necessary when using a ducklake database, but
    # serves more as a hint for cases where the path does not use the ducklake: scheme,
    # which is the case in fully managed ducklake in MotherDuck.
    is_ducklake: Optional[bool] = None

    # Optional per-catalog capability overrides for this attachment
    capabilities: Optional[CatalogCapabilities] = None

    def __post_init__(self) -> None:
        if self.options is not None:
            options_lower = normalize_options(self.options, context="attachment option")
            conflicts = []
            if self.type and "type" in options_lower:
                conflicts.append("type")
            if self.secret and "secret" in options_lower:
                conflicts.append("secret")
            if self.read_only and "read_only" in options_lower:
                conflicts.append("read_only")

            if conflicts:
                raise DbtRuntimeError(
                    f"Attachment option(s) {conflicts} specified in both direct fields and options dict. "
                    f"Please specify each option in only one location."
                )
            self.options = options_lower

    @property
    def effective_type(self) -> Optional[Any]:
        if self.type:
            return self.type
        return self.options.get("type") if self.options else None

    @property
    def effective_secret(self) -> Optional[Any]:
        if self.secret:
            return self.secret
        return self.options.get("secret") if self.options else None

    @property
    def is_read_only(self) -> bool:
        if self.read_only:
            return True
        if self.options and "read_only" in self.options:
            return parse_bool_option(self.options["read_only"], option_name="read_only")
        return False

    def to_sql(self) -> str:
        # remove query parameters from MotherDuck paths (not supported in ATTACH)
        path = self.path
        parsed = urlparse(path)
        if parsed.scheme in MOTHERDUCK_SCHEMES:
            path = path.split("?", 1)[0]
        base = f"ATTACH IF NOT EXISTS '{escape_sql_string(path)}'"
        if self.alias:
            base += f" AS {self.alias}"

        options_lower = self.options or {}

        # Collect all options, prioritizing direct fields over options dict
        all_options = []

        # Add legacy options for backward compatibility
        option_type = self.effective_type
        if option_type:
            all_options.append(f"TYPE {option_type}")

        option_secret = self.effective_secret
        if option_secret:
            all_options.append(f"SECRET {option_secret}")

        if self.is_read_only:
            all_options.append("READ_ONLY")

        # Add arbitrary options from the options dict (excluding handled ones)
        handled_keys = {"type", "secret", "read_only"}
        for key, value in options_lower.items():
            if key in handled_keys:
                continue

            # Format the option appropriately
            if isinstance(value, bool):
                # A false value is passed explicitly: some options default to
                # true, such as DuckLake's CREATE_IF_NOT_EXISTS.
                if value:
                    all_options.append(key.upper())
                else:
                    all_options.append(f"{key.upper()} false")
            elif value is not None:
                # Quote string values for DuckDB SQL compatibility
                if isinstance(value, str):
                    # Only quote if not already quoted (single or double quotes)
                    stripped_value = value.strip()
                    if len(stripped_value) >= 2 and (
                        (stripped_value.startswith("'") and stripped_value.endswith("'"))
                        or (stripped_value.startswith('"') and stripped_value.endswith('"'))
                    ):
                        all_options.append(f"{key.upper()} {value}")
                    else:
                        all_options.append(f"{key.upper()} '{escape_sql_string(value)}'")
                else:
                    all_options.append(f"{key.upper()} {value}")

        if all_options:
            joined = ", ".join(all_options)
            base += f" ({joined})"
        return base


@dataclass
class PluginConfig(dbtClassMixin):
    module: str

    alias: Optional[str] = None

    # A plugin-specific set of configuration options
    config: Optional[Dict[str, Any]] = None


@dataclass
class Retries(dbtClassMixin):
    # The number of times to attempt the initial duckdb.connect call
    # (to wait for another process to free the lock on the DB file)
    connect_attempts: int = 1

    # The number of times to attempt to execute a DuckDB query that throws
    # one of the retryable exceptions
    query_attempts: Optional[int] = None

    # The list of exceptions that we are willing to retry on
    retryable_exceptions: List[str] = field(default_factory=lambda: ["IOException"])


@dataclass
class Extension(dbtClassMixin):
    name: str
    repo: str


# DuckDB accepts letters, digits, '_' and '-' in extension repository names,
# plus dot-separated domain names (e.g. aws.amazon.com) for host-based discovery.
EXTENSION_REPOSITORY_NAME_PATTERN = re.compile(r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*$")

# The repositories that DuckDB ships with; these cannot be (re)declared in a profile
BUILTIN_EXTENSION_REPOSITORIES = frozenset(
    ["core", "core_nightly", "community", "local_build_debug", "local_build_release"]
)


@dataclass
class ExtensionRepository(dbtClassMixin):
    """A custom, signed DuckDB (2.0+) extension repository to register on connect."""

    # The name used to refer to the repository, e.g. `INSTALL a5 FROM query_farm`
    # or a host domain such as `aws.amazon.com` for .well-known discovery
    name: str

    # The URL prefix that the repository serves its extensions from; optional when
    # `name` is a domain name (e.g. `aws.amazon.com`) resolved via .well-known
    prefix: Optional[str] = None

    # An optional RSA public key (PEM, or the base64 body of the PEM) to pin;
    # if it is omitted, DuckDB fetches the key from the repository on first use
    public_key: Optional[str] = None

    def __post_init__(self):
        if not EXTENSION_REPOSITORY_NAME_PATTERN.match(self.name or ""):
            raise DbtRuntimeError(
                f"Invalid extension repository name '{self.name}': names can only "
                "contain letters, digits, '_', '-' or dot-separated domain labels"
            )
        # DuckDB lower-cases repository names, even quoted ones
        self.name = self.name.lower()
        if self.name in BUILTIN_EXTENSION_REPOSITORIES:
            raise DbtRuntimeError(
                f"Extension repository '{self.name}' is built into DuckDB and cannot be declared"
            )
        self.prefix = self.prefix or None
        if not self.prefix and "." not in self.name:
            raise DbtRuntimeError(
                f"Extension repository '{self.name}' must specify a prefix "
                "(or be a domain name like 'aws.amazon.com')"
            )


@dataclass
class FlightConfig(dbtClassMixin):
    """Settings for running Python models on MotherDuck Flights.
    Only consulted for models submitted with `submission_method: flight`.
    """

    # Submit every Python model to a Flight. Models can opt back out with
    # `submission_method: local`.
    enabled_by_default: bool = False

    # Label of the MotherDuck access token the Flight uses at runtime; its
    # scope must cover every database the model touches. The runtime injects
    # it as MOTHERDUCK_TOKEN, a reserved variable, so the token from
    # `path`/`config_options` cannot be forwarded instead. Defaults to
    # MotherDuck's built-in Flights token.
    access_token_name: Optional[str] = None

    # Per-run timeout enforced by MotherDuck; 0 means none, None the plan default.
    max_runtime_sec: Optional[int] = None

    # Runner size for every Flight: F4, F16 or F32, named after the runner's
    # memory in GB. None uses the plan default (F16, or the plan cap when that
    # is smaller). A model can override this with `instance_type` in its config.
    instance_type: Optional[str] = None

    # How long dbt waits for a run before cancelling it.
    timeout_sec: int = 3600

    # How often to poll a running Flight.
    poll_interval_sec: float = 2.0

    # Lines of a failed run's log to inline in the dbt error. A Flight log
    # includes the whole dependency install, so this defaults to off and the
    # error points at the log instead.
    log_lines: int = 0

    # Overrides the MotherDuck UI link to a run's logs; takes {flight_id} and
    # {run_number}.
    log_url_template: Optional[str] = None

    # Requirements added to every Flight, on top of each model's `packages`.
    requirements: Optional[List[str]] = None

    # Version to pin `duckdb` to inside the Flight; defaults to the local
    # client's version, which MotherDuck is known to accept.
    duckdb_version: Optional[str] = None


@dataclass
class DuckDBCredentials(Credentials):
    database: str = "main"
    schema: str = "main"
    path: str = ":memory:"

    # Any connection-time configuration information that we need to pass
    # to DuckDB (e.g., if we need to enable using unsigned extensions)
    config_options: Optional[Dict[str, Any]] = None

    # any DuckDB extensions we want to install and load (httpfs, parquet, etc.)
    extensions: Optional[List[Union[str, Dict[str, str]]]] = None

    # custom (DuckDB 2.0+) extension repositories to register before installing
    # and loading the extensions above; see the ExtensionRepository dataclass
    extension_repositories: Optional[List[ExtensionRepository]] = None

    # any additional pragmas we want to configure on our DuckDB connections;
    # a list of the built-in pragmas can be found here:
    # https://duckdb.org/docs/sql/configuration
    # (and extensions may add their own pragmas as well)
    settings: Optional[Dict[str, Any]] = None

    # secrets for connecting to cloud services AWS S3, Azure, Cloudfare R2,
    # Google Cloud and Huggingface.
    secrets: Optional[List[Dict[str, Any]]] = None

    # the root path to use for any external materializations that are specified
    # in this dbt project; defaults to "." (the current working directory)
    external_root: str = "."

    # identify whether to use the default credential provider chain for AWS/GCloud
    # instead of statically defined environment variables
    use_credential_provider: Optional[str] = None

    # A list of additional databases that should be attached to the running
    # DuckDB instance to make them available for use in models; see the
    # schema for the Attachment dataclass above for what fields it can contain
    attach: Optional[List[Attachment]] = None

    # A list of filesystems to attach to the DuckDB database via the fsspec
    # interface; see https://duckdb.org/docs/guides/python/filesystems.html
    #
    # Each dictionary entry must have a "fs" entry to indicate which
    # fsspec implementation should be loaded, and then an arbitrary additional
    # number of key-value pairs that will be passed as arguments to the fsspec
    # registry method.
    filesystems: Optional[List[Dict[str, Any]]] = None

    # A list of dbt-duckdb plugins that can be used to customize the
    # behavior of loading source data and/or storing the relations that are
    # created by SQL or Python models; see the plugins module for more details.
    plugins: Optional[List[PluginConfig]] = None

    # Whether to disable transactions when executing SQL statements; this
    # is useful when we would like the resulting DuckDB database file to
    # be as small as possible.
    disable_transactions: bool = False

    # Whether to keep the DuckDB connection open between invocations of dbt
    keep_open: bool = True

    # A list of paths to Python modules that should be loaded into the
    # running Python environment when dbt is invoked; this is useful for
    # loading custom dbt-duckdb plugins or locally defined modules that
    # provide helper functions for dbt Python models.
    module_paths: Optional[List[str]] = None

    # An optional strategy for allowing retries when certain types of
    # exceptions occur on a model run (e.g., IOExceptions that were caused
    # by networking issues)
    retries: Optional[Retries] = None

    # Settings for running Python models on MotherDuck Flights instead of in
    # the local dbt process; see the FlightConfig dataclass above. Deliberately
    # absent from _connection_keys(), which dbt logs: access_token_name names a
    # MotherDuck token and does not belong in the output.
    flights: Optional[FlightConfig] = None

    # An optional flag to indicate whether the database is a ducklake database,
    # so that the adapter can generate queries that work for ducklake.
    # This is not always necessary when using a ducklake database, but
    # serves more as a hint for cases where the path does not use the ducklake: scheme,
    # which is the case in fully managed ducklake in MotherDuck.
    is_ducklake: Optional[bool] = None

    # Optional per-catalog capability overrides for the primary database
    capabilities: Optional[CatalogCapabilities] = None

    # The access token to use when connecting to MotherDuck (i.e., when the
    # path or an attached database uses the md: scheme); equivalent to
    # setting motherduck_token in the settings dictionary.
    motherduck_token: Optional[str] = None

    def __post_init__(self):
        self.settings = self.settings or {}
        normalized_settings = normalize_options(self.settings, context="setting")

        if self.motherduck_token:
            for key in ("motherduck_token", "token"):
                existing_token = normalized_settings.get(key)
                if existing_token is not None and existing_token != self.motherduck_token:
                    raise DbtRuntimeError(
                        "Conflicting values for motherduck_token found in the profile; "
                        "please set it in only one place"
                    )
            for key in [k for k in self.settings if str(k).lower() == "motherduck_token"]:
                self.settings.pop(key, None)
            self.settings["motherduck_token"] = self.motherduck_token
        self.secrets = self.secrets or []
        self._secrets = []

        # Build set of ducklake database names for efficient lookup
        self._ducklake_dbs = set()
        self._ducklake_metadata: Dict[str, _DuckLakeMetadataInfo] = {}

        if self.is_ducklake or "ducklake:" in self.path.lower():
            primary_db = self.path_derived_database_name(self.path).casefold()
            self._ducklake_dbs.add(primary_db)
            self._ducklake_metadata[primary_db] = _DuckLakeMetadataInfo()

        # Per-catalog capability overrides by (casefolded) database name; the
        # adapter fills any capability left unset from catalog-type defaults.
        self._catalog_capabilities: Dict[str, CatalogCapabilities] = {}
        if self.capabilities is not None:
            self._catalog_capabilities[self.database.casefold()] = self.capabilities

        if self.attach:
            for attachment in self.attach:
                is_ducklake_flag = getattr(attachment, "is_ducklake", None)
                path = getattr(attachment, "path", None)
                alias = getattr(attachment, "alias", None)
                attach_type = attachment.effective_type

                # Detect ducklake by the is_ducklake flag, the attachment type
                # (ATTACH ... (TYPE ducklake)), or the path scheme. Be lenient on case.
                if (
                    (isinstance(is_ducklake_flag, bool) and is_ducklake_flag)
                    or (isinstance(attach_type, str) and attach_type.lower() == "ducklake")
                    or (isinstance(path, str) and "ducklake:" in path.lower())
                ):
                    db_key = (
                        alias.casefold()
                        if alias
                        else self.path_derived_database_name(path).casefold()
                    )
                    self._ducklake_dbs.add(db_key)
                    opts = attachment.options or {}
                    self._ducklake_metadata[db_key] = _DuckLakeMetadataInfo(
                        metadata_catalog=self._strip_sql_quotes(opts.get("metadata_catalog")),
                        metadata_schema=self._strip_sql_quotes(opts.get("metadata_schema")),
                        time_travel=(
                            opts.get("snapshot_version") is not None
                            or opts.get("snapshot_time") is not None
                        ),
                    )

                capabilities = getattr(attachment, "capabilities", None)
                if capabilities is not None:
                    database = self._attachment_database_name(attachment, attach_type)
                    if database is None:
                        raise DbtRuntimeError(
                            "capabilities are set on an attachment without an alias whose "
                            "database name cannot be derived from its path; set an alias "
                            "on the attachment so its capabilities can be resolved"
                        )
                    key = database.casefold()
                    existing = self._catalog_capabilities.get(key)
                    self._catalog_capabilities[key] = (
                        capabilities
                        if existing is None
                        else _merge_catalog_capabilities(existing, capabilities)
                    )

        # Add MotherDuck plugin if the path is a MotherDuck database
        # and plugin was not specified in profile.yml
        if self.is_motherduck:
            if self.plugins is None:
                self.plugins = []
            if "motherduck" not in [plugin.module for plugin in self.plugins]:
                self.plugins.append(PluginConfig(module="motherduck"))

        # For backward compatibility, to be deprecated in the future
        if self.use_credential_provider:
            if self.use_credential_provider == "aws":
                self.secrets.append({"type": "s3", "provider": "credential_chain"})
            else:
                raise ValueError(
                    "Unsupported value for use_credential_provider: "
                    + self.use_credential_provider
                )

        if self.secrets:
            self._secrets = []
            for num, secret in enumerate(self.secrets):
                normalized_secret = normalize_options(secret, context="secret option")
                secret_type = normalized_secret.pop("type")
                secret_name = normalized_secret.pop("name", f"{DEFAULT_SECRET_PREFIX}{num + 1}")
                self._secrets.append(
                    Secret.create(
                        secret_type=secret_type,
                        name=secret_name,
                        **normalized_secret,
                    )
                )

    def secrets_sql(self) -> List[str]:
        return [secret.to_sql() for secret in self._secrets]

    @property
    def motherduck_attach(self):
        # Check if any MotherDuck paths are attached
        attach = []
        for attached_db in self.attach or []:
            parsed = urlparse(attached_db.path)
            if self._is_motherduck(parsed.scheme):
                attach.append(attached_db)
        return attach

    @property
    def is_motherduck_attach(self):
        return len(self.motherduck_attach) > 0

    @property
    def is_motherduck_database(self):
        # Whether the *primary* connection (as opposed to an attached database)
        # is a MotherDuck database; only these connections are registered with
        # MotherDuck's instance cache.
        parsed = urlparse(self.path)
        return self._is_motherduck(parsed.scheme)

    @property
    def is_motherduck(self):
        return self.is_motherduck_database or self.is_motherduck_attach

    @staticmethod
    def _is_motherduck(scheme: str) -> bool:
        return scheme in MOTHERDUCK_SCHEMES

    @staticmethod
    def path_derived_database_name(path: Optional[Any]) -> str:
        if path is None or path == ":memory:":
            return "memory"
        parsed = urlparse(str(path))
        base_file = os.path.basename(parsed.path)
        inferred_db_name = os.path.splitext(base_file)[0]
        if DuckDBCredentials._is_motherduck(parsed.scheme):
            if inferred_db_name == "":
                inferred_db_name = "my_db"
        elif parsed.scheme.lower() == "ducklake":
            parsed_ducklake = urlparse(inferred_db_name)
            inferred_db_name = parsed_ducklake.path
        else:
            # DuckDB names the catalog after the first non-empty dot-separated part
            # of the file name, e.g. "my.db.duckdb" -> "my", ".hidden.duckdb" -> "hidden"
            inferred_db_name = base_file.lstrip(".").split(".")[0]

        return inferred_db_name

    @staticmethod
    def _is_duckdb_backed_attachment(attach_data: Dict[Any, Any]) -> bool:
        """Whether DuckDB stores the catalog of this attachment itself, in which case an
        unaliased attachment is registered under its path-derived name. The type may be
        given either as the `type` field or as `options: {type: ...}`, as in to_sql()."""
        attach_type = attach_data.get("type")
        if attach_type is None:
            options = attach_data.get("options")
            if isinstance(options, dict):
                attach_type = normalize_options(options, context="attachment option").get("type")
        if attach_type is None:
            return True
        return str(attach_type).lower() in DUCKDB_BACKED_ATTACHMENT_TYPES

    @staticmethod
    def _attachment_database_name(
        attachment: Attachment, attach_type: Optional[Any]
    ) -> Optional[str]:
        """The name DuckDB registers an attachment under, or None when it cannot be
        derived: the alias when set, else the path-derived name for DuckDB-backed
        attachments (see DUCKDB_BACKED_ATTACHMENT_TYPES)."""
        if attachment.alias:
            return attachment.alias
        if attach_type is None or str(attach_type).lower() in DUCKDB_BACKED_ATTACHMENT_TYPES:
            return DuckDBCredentials.path_derived_database_name(attachment.path)
        return None

    def configured_uses_remote_temp_schema(self, database: str) -> Optional[bool]:
        """The profile-configured uses_remote_temp_schema for a catalog, or None
        when the catalog-type default applies."""
        if not database:
            return None
        configured = self._catalog_capabilities.get(database.casefold())
        return configured.uses_remote_temp_schema if configured else None

    @staticmethod
    def _strip_sql_quotes(value: Any) -> Optional[str]:
        if value is None:
            return None
        text = str(value).strip()
        if len(text) >= 2 and text[0] == text[-1] and text[0] in ("'", '"'):
            quote = text[0]
            text = text[1:-1].replace(quote + quote, quote)
        return text or None

    def ducklake_metadata_target(self, database: str) -> Optional[tuple[str, Optional[str]]]:
        """Return `(metadata_catalog, metadata_schema)` for a DuckLake database,
        or None when its metadata catalog cannot be queried directly (non-DuckLake,
        MotherDuck-managed DuckLake, or time-travel attachments)."""
        if not database:
            return None
        key = database.casefold()
        if key not in self._ducklake_dbs:
            return None
        if self.is_motherduck_catalog(database):
            return None
        info = self._ducklake_metadata.get(key, _DuckLakeMetadataInfo())
        if info.time_travel:
            return None
        catalog = info.metadata_catalog or f"__ducklake_metadata_{database}"
        return catalog, info.metadata_schema

    def is_motherduck_catalog(self, database: str) -> bool:
        """Whether the profile identifies this catalog as a MotherDuck catalog:
        the primary database on an md: path, or an md: attachment."""
        if not database:
            return False
        key = database.casefold()
        if self.is_motherduck_database and (
            key == self.path_derived_database_name(self.path).casefold()
        ):
            return True
        for attachment in self.motherduck_attach:
            name = self._attachment_database_name(attachment, attachment.effective_type)
            if name is not None and name.casefold() == key:
                return True
        return False

    def remote_temp_schema_databases(self) -> List[str]:
        """Catalogs that stage incrementals through a remote temporary schema
        and can hold one: catalogs whose type defaults to
        uses_remote_temp_schema=True (e.g. MotherDuck, Athena, Quack), plus
        others opted in via the uses_remote_temp_schema capability. Read-only
        attachments and attachments whose catalog name cannot be derived are
        skipped, since no temp schema can be created in them up front."""
        databases: List[str] = []

        def include(name: Optional[str], catalog_kind: Optional[str]) -> None:
            if name is None:
                return
            configured = self._catalog_capabilities.get(name.casefold())
            if resolve_catalog_capabilities(catalog_kind, configured).uses_remote_temp_schema:
                if name.casefold() not in {db.casefold() for db in databases}:
                    databases.append(name)

        # self.database may name an attachment rather than the path database,
        # so consider the two separately.
        include(
            self.path_derived_database_name(self.path),
            "motherduck" if self.is_motherduck_database else None,
        )
        include(
            self.database,
            "motherduck" if self.is_motherduck_catalog(self.database) else None,
        )
        for attachment in self.attach or []:
            if attachment.is_read_only:
                continue
            attach_type = attachment.effective_type
            scheme = urlparse(attachment.path).scheme.lower()
            if self._is_motherduck(scheme):
                catalog_kind: Optional[str] = "motherduck"
                name = self._attachment_database_name(attachment, attach_type)
            elif attach_type is not None:
                catalog_kind = str(attach_type).lower()
                name = self._attachment_database_name(attachment, attach_type)
            elif scheme == "quack":
                catalog_kind = "quack"
                name = attachment.alias
            else:
                catalog_kind = None
                name = self._attachment_database_name(attachment, attach_type)
            include(name, catalog_kind)
        return databases

    @staticmethod
    def _normalize_extension_repositories(data: Dict[Any, Any]) -> Dict[Any, Any]:
        if isinstance(data.get("extension_repositories"), list):
            data = dict(data)
            data["extension_repositories"] = [
                {"name": repo} if isinstance(repo, str) else repo
                for repo in data["extension_repositories"]
            ]
        return data

    @classmethod
    def translate_aliases(cls, kwargs: Dict[str, Any], recurse: bool = False) -> Dict[str, Any]:
        # dbt-core runs cls.validate() before from_dict() / __pre_deserialize__(),
        # so bare-string host repository entries must be expanded here to pass schema validation.
        result = super().translate_aliases(kwargs, recurse)
        return cls._normalize_extension_repositories(result)

    @classmethod
    def __pre_deserialize__(cls, data: Dict[Any, Any]) -> Dict[Any, Any]:
        data = super().__pre_deserialize__(data)
        if "remote" in data:
            raise DbtRuntimeError(
                "The 'remote' profile field is no longer supported: Buena Vista remote "
                "environments were removed in dbt-duckdb 1.12.0. Remove the 'remote' block "
                "and set 'path' to the database to connect to."
            )
        data = cls._normalize_extension_repositories(data)
        path = data.get("path")
        path_db_name = cls.path_derived_database_name(path)

        # The database field may also name an attached database: by its alias, or, when
        # no alias is given and the attachment is DuckDB-backed (no `type`, or one of
        # DUCKDB_BACKED_ATTACHMENT_TYPES), by the name DuckDB derives from its path.
        # Attachments of any other type must be aliased to be referred to here.
        attached_db_names = []
        for attach_data in data.get("attach") or []:
            if not isinstance(attach_data, dict):
                continue
            if attach_data.get("alias"):
                attached_db_names.append(attach_data["alias"])
            elif attach_data.get("path") and cls._is_duckdb_backed_attachment(attach_data):
                attached_db_names.append(cls.path_derived_database_name(attach_data["path"]))

        database_from_data = data.get("database")
        database_matches_attachment = isinstance(
            database_from_data, str
        ) and database_from_data.casefold() in {name.casefold() for name in attached_db_names}

        if path_db_name and "database" not in data:
            data["database"] = path_db_name
        elif path_db_name and (
            not isinstance(database_from_data, str)
            or database_from_data.casefold() != path_db_name.casefold()
        ):
            # Allow database name to differ from path_db if it names an attached database
            if not database_matches_attachment:
                raise DbtRuntimeError(
                    "Inconsistency detected between 'path' and 'database' fields in profile; "
                    f"the 'database' property must be set to '{path_db_name}' to match the "
                    "'path', or to the name of one of the attached databases"
                )
        elif not path_db_name:
            raise DbtRuntimeError(
                "Unable to determine target database name from 'path' field in profile"
            )
        return data

    @property
    def unique_field(self) -> str:
        """
        This property returns a unique field for the database connection.
        It returns the path and external root as a string.
        """
        return self.path + self.external_root

    @property
    def type(self):
        return "duckdb"

    def _connection_keys(self):
        return (
            "database",
            "schema",
            "path",
            "config_options",
            "extensions",
            "extension_repositories",
            "settings",
            "external_root",
            "use_credential_provider",
            "attach",
            "filesystems",
            "plugins",
            "disable_transactions",
        )
