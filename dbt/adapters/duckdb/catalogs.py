import threading
from dataclasses import dataclass
from dataclasses import fields
from functools import cached_property
from typing import Any
from typing import Callable
from typing import Dict
from typing import NamedTuple
from typing import Optional
from typing import Set

from dbt_common.dataclass_schema import dbtClassMixin
from dbt_common.exceptions import DbtRuntimeError
from packaging.version import Version

from dbt.adapters.duckdb.constants import DUCKLAKE_ALTER_RENAME_FIX_VERSION
from dbt.adapters.duckdb.constants import ICEBERG_CREATE_OR_REPLACE_VERSION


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

    supports_create_or_replace: Optional[bool] = None


_CAPABILITY_FIELD_NAMES = tuple(f.name for f in fields(CatalogCapabilities))


def merge_catalog_capabilities(
    base: CatalogCapabilities, override: CatalogCapabilities
) -> CatalogCapabilities:
    """Overlay the capabilities set on `override` onto `base`."""
    return CatalogCapabilities(
        **{
            name: (
                getattr(override, name)
                if getattr(override, name) is not None
                else getattr(base, name)
            )
            for name in _CAPABILITY_FIELD_NAMES
        }
    )


class DuckLakeMetadataInfo(NamedTuple):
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
    supports_create_or_replace: bool = False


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
        **{
            name: (
                getattr(configured, name)
                if getattr(configured, name) is not None
                else getattr(defaults, name)
            )
            for name in _CAPABILITY_FIELD_NAMES
        }
    )


def _extract_database(relation_or_db: Any) -> Optional[str]:
    if relation_or_db is None:
        return None
    if isinstance(relation_or_db, str):
        return relation_or_db or None
    database = getattr(relation_or_db, "database", None)
    return str(database) if database else None


class CatalogInfo:
    """Lazy view of a catalog's resolved capabilities and metadata.

    Profile-only facts (such as `is_ducklake`, `ducklake_metadata_prefix`, and
    explicit capability overrides) never trigger live database queries. Live
    metadata (`duckdb_databases()` and `version()`) is queried only when a
    property actually requires it.
    """

    def __init__(self, resolver: "CatalogResolver", database: Optional[str]) -> None:
        self._resolver = resolver
        self._database = database

    @cached_property
    def is_ducklake(self) -> bool:
        return self._resolver.is_ducklake(self._database)

    @cached_property
    def catalog_type(self) -> Optional[str]:
        if not self._database:
            return None
        return self._resolver.catalog_type(self._database)

    @cached_property
    def _configured(self) -> Optional[CatalogCapabilities]:
        if not self._database:
            return None
        return self._resolver._credentials._catalog_capabilities.get(self._database.casefold())

    @cached_property
    def _resolved(self) -> ResolvedCatalogCapabilities:
        if not self._database:
            return DEFAULT_CATALOG_CAPABILITIES
        # The profile's DuckLake detection wins over the live type: MotherDuck-managed
        # DuckLake catalogs report as "motherduck" in duckdb_databases().
        catalog_kind = "ducklake" if self.is_ducklake else self.catalog_type
        return resolve_catalog_capabilities(catalog_kind, self._configured)

    def _capability(self, name: str) -> bool:
        configured = self._configured
        if configured is not None:
            override = getattr(configured, name)
            if override is not None:
                return override
        return getattr(self._resolved, name)

    @property
    def supports_rename(self) -> bool:
        return self._capability("supports_rename")

    @property
    def supports_drop_cascade(self) -> bool:
        return self._capability("supports_drop_cascade")

    @property
    def supports_transactions(self) -> bool:
        return self._capability("supports_transactions")

    @property
    def supports_foreign_keys(self) -> bool:
        return self._capability("supports_foreign_keys")

    @property
    def rebuild_indexes_on_alter(self) -> bool:
        return self._capability("rebuild_indexes_on_alter")

    @property
    def native_partitioned_by(self) -> bool:
        if self.is_ducklake:
            return False
        return self._capability("native_partitioned_by")

    @property
    def supports_create_or_replace(self) -> bool:
        configured = self._configured
        if configured is not None and configured.supports_create_or_replace is not None:
            return configured.supports_create_or_replace
        if self.is_ducklake or self.catalog_type != "iceberg":
            return self._resolved.supports_create_or_replace
        return self._resolver._get_duckdb_version() >= Version(ICEBERG_CREATE_OR_REPLACE_VERSION)

    @cached_property
    def uses_remote_temp_schema(self) -> bool:
        if not self._database:
            return False
        configured = self._configured
        if configured is not None and configured.uses_remote_temp_schema is not None:
            return configured.uses_remote_temp_schema
        # MotherDuck-ness is a profile fact, and it wins over the ducklake
        # kind default for MotherDuck-managed DuckLake catalogs.
        if self._resolver._credentials.is_motherduck_catalog(self._database):
            return True
        # The catalog-type default queries duckdb_databases(), which needs a
        # live connection; without one (e.g. at compile time, or on a stale
        # closed connection) the profile-based answer above is the best
        # available, so fall back to it instead of failing.
        if not self._resolver._has_connection():
            return False
        # Remote transports wrapping another format (e.g. a DuckLake catalog
        # behind a Quack server) resolve catalog_kind to the inner format for
        # DDL, but still require remote temp staging from the live type.
        try:
            live_type = self.catalog_type
        except DbtRuntimeError:
            return False
        if live_type is None:
            return False
        return resolve_catalog_capabilities(live_type).uses_remote_temp_schema

    @cached_property
    def use_ducklake_table_workarounds(self) -> bool:
        if not self.is_ducklake or not self._resolver._has_connection():
            return False
        try:
            return self._resolver._get_duckdb_version() < Version(
                DUCKLAKE_ALTER_RENAME_FIX_VERSION
            )
        except DbtRuntimeError:
            return False

    @property
    def ducklake_metadata_prefix(self) -> Optional[str]:
        return self._resolver.ducklake_metadata_prefix(self._database)


class CatalogResolver:
    """Resolves per-catalog capabilities, live database types, and DuckLake metadata targets."""

    def __init__(
        self,
        credentials: Any,
        *,
        execute: Callable[..., Any],
        get_connection: Callable[[], Any],
        get_duckdb_version: Callable[[], Version],
        quote: Callable[[str], str],
    ) -> None:
        self._credentials = credentials
        self._execute = execute
        self._get_connection = get_connection
        self._get_duckdb_version = get_duckdb_version
        self._quote = quote
        self._lock = threading.RLock()
        self._catalog_types: Optional[Dict[str, str]] = None
        self._ducklake_metadata_fallback_dbs: Set[str] = set()

    def _has_connection(self) -> bool:
        return self._get_connection() is not None

    def is_ducklake(self, database: Optional[str]) -> bool:
        if not database:
            return False
        return database.casefold() in self._credentials._ducklake_dbs

    def catalog_type(self, database: str) -> Optional[str]:
        db_key = database.casefold()
        with self._lock:
            # Re-query on a cache miss so databases attached after the first
            # lookup (e.g. via a hook or run-operation) are still discovered.
            if self._catalog_types is None or db_key not in self._catalog_types:
                _, table = self._execute(
                    "select database_name, type from duckdb_databases()",
                    fetch=True,
                )
                self._catalog_types = {
                    str(row[0]).casefold(): str(row[1]).casefold() for row in table
                }
            return self._catalog_types.get(db_key)

    def ducklake_metadata_prefix(self, relation_or_db: Any) -> Optional[str]:
        """Return the quoted SQL catalog/schema prefix for a DuckLake database's
        metadata tables, or None when listing should use `duckdb_tables()`/`duckdb_views()`."""
        database = _extract_database(relation_or_db)
        if not database:
            return None
        db_key = database.casefold()
        with self._lock:
            if db_key in self._ducklake_metadata_fallback_dbs:
                return None
        connection = self._get_connection()
        if connection is not None and connection.transaction_open:
            # Metadata tables only contain committed snapshots; inside an open
            # transaction fall back so uncommitted tables remain visible.
            return None
        target = self._credentials.ducklake_metadata_target(database)
        if target is None:
            return None
        catalog, schema = target
        quoted_catalog = self._quote(catalog)
        if schema:
            quoted_schema = self._quote(schema)
            return f"{quoted_catalog}.{quoted_schema}"
        return quoted_catalog

    def mark_ducklake_metadata_fallback(self, database: str) -> None:
        with self._lock:
            self._ducklake_metadata_fallback_dbs.add(database.casefold())

    @staticmethod
    def is_ducklake_metadata_fallback_error(exc: Exception) -> bool:
        """Whether a DuckLake metadata query failed because the metadata catalog
        or tables aren't accessible under the expected names (not a transient error)."""
        msg = str(exc).lower()
        return any(
            marker in msg
            for marker in (
                "does not exist",
                "catalog error",
                "binder error",
                "permission denied",
            )
        )

    def capabilities(self, relation_or_db: Any) -> CatalogInfo:
        """Return a lazy CatalogInfo view for a relation or database name."""
        return CatalogInfo(self, _extract_database(relation_or_db))
