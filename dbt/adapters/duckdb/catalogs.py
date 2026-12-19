import threading
from dataclasses import dataclass
from dataclasses import fields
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


class CatalogInfo(NamedTuple):
    """Full resolved catalog capabilities and metadata for a relation or database."""

    supports_rename: bool
    supports_drop_cascade: bool
    supports_transactions: bool
    supports_foreign_keys: bool
    rebuild_indexes_on_alter: bool
    native_partitioned_by: bool
    uses_remote_temp_schema: bool
    is_ducklake: bool
    use_ducklake_table_workarounds: bool
    catalog_type: Optional[str]
    ducklake_metadata_prefix: Optional[str]


DEFAULT_CATALOG_INFO = CatalogInfo(
    supports_rename=DEFAULT_CATALOG_CAPABILITIES.supports_rename,
    supports_drop_cascade=DEFAULT_CATALOG_CAPABILITIES.supports_drop_cascade,
    supports_transactions=DEFAULT_CATALOG_CAPABILITIES.supports_transactions,
    supports_foreign_keys=DEFAULT_CATALOG_CAPABILITIES.supports_foreign_keys,
    rebuild_indexes_on_alter=DEFAULT_CATALOG_CAPABILITIES.rebuild_indexes_on_alter,
    native_partitioned_by=DEFAULT_CATALOG_CAPABILITIES.native_partitioned_by,
    uses_remote_temp_schema=DEFAULT_CATALOG_CAPABILITIES.uses_remote_temp_schema,
    is_ducklake=False,
    use_ducklake_table_workarounds=False,
    catalog_type=None,
    ducklake_metadata_prefix=None,
)


def _extract_database(relation_or_db: Any) -> Optional[str]:
    if relation_or_db is None:
        return None
    if isinstance(relation_or_db, str):
        return relation_or_db or None
    database = getattr(relation_or_db, "database", None)
    return str(database) if database else None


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

    def is_ducklake(self, database: Optional[str]) -> bool:
        if not database:
            return False
        return database.casefold() in self._credentials._ducklake_dbs

    def catalog_type(self, database: str) -> Optional[str]:
        with self._lock:
            if self._catalog_types is None:
                _, table = self._execute(
                    "select database_name, type from duckdb_databases()",
                    fetch=True,
                )
                self._catalog_types = {
                    str(row[0]).casefold(): str(row[1]).casefold() for row in table
                }
            return self._catalog_types.get(database.casefold())

    def _safe_catalog_type(self, database: str) -> Optional[str]:
        try:
            return self.catalog_type(database)
        except DbtRuntimeError:
            return None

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

    def uses_remote_temp_schema(self, relation_or_db: Any) -> bool:
        """Whether incremental staging for this relation/database uses a remote temp schema."""
        database = _extract_database(relation_or_db)
        if not database:
            return False
        configured = self._credentials.configured_uses_remote_temp_schema(database)
        if configured is not None:
            return configured
        if self._credentials.is_motherduck_catalog(database):
            return True
        if self._get_connection() is None:
            return False
        live_type = self._safe_catalog_type(database)
        if live_type is None:
            return False
        return resolve_catalog_capabilities(live_type).uses_remote_temp_schema

    def capabilities(self, relation_or_db: Any) -> CatalogInfo:
        """Resolve all capabilities and metadata for a relation or database name."""
        database = _extract_database(relation_or_db)
        if not database:
            return DEFAULT_CATALOG_INFO

        key = database.casefold()
        is_ducklake = key in self._credentials._ducklake_dbs
        configured: Optional[CatalogCapabilities] = self._credentials._catalog_capabilities.get(
            key
        )
        live_type = self._safe_catalog_type(database)

        # The profile's DuckLake detection wins over the live type: MotherDuck-managed
        # DuckLake catalogs report as "motherduck" in duckdb_databases().
        catalog_kind = "ducklake" if is_ducklake else live_type
        resolved = resolve_catalog_capabilities(catalog_kind, configured)

        # Resolve uses_remote_temp_schema with profile precedence:
        # explicit override > MotherDuck profile fact > catalog-kind default > live transport type.
        if configured is not None and configured.uses_remote_temp_schema is not None:
            uses_remote_temp = configured.uses_remote_temp_schema
        elif self._credentials.is_motherduck_catalog(database):
            uses_remote_temp = True
        elif resolved.uses_remote_temp_schema:
            uses_remote_temp = True
        elif live_type is not None:
            uses_remote_temp = resolve_catalog_capabilities(live_type).uses_remote_temp_schema
        else:
            uses_remote_temp = False

        use_ducklake_workarounds = False
        if is_ducklake and self._get_connection() is not None:
            try:
                use_ducklake_workarounds = self._get_duckdb_version() < Version(
                    DUCKLAKE_ALTER_RENAME_FIX_VERSION
                )
            except DbtRuntimeError:
                use_ducklake_workarounds = False

        return CatalogInfo(
            supports_rename=resolved.supports_rename,
            supports_drop_cascade=resolved.supports_drop_cascade,
            supports_transactions=resolved.supports_transactions,
            supports_foreign_keys=resolved.supports_foreign_keys,
            rebuild_indexes_on_alter=resolved.rebuild_indexes_on_alter,
            native_partitioned_by=False if is_ducklake else resolved.native_partitioned_by,
            uses_remote_temp_schema=uses_remote_temp,
            is_ducklake=is_ducklake,
            use_ducklake_table_workarounds=use_ducklake_workarounds,
            catalog_type=live_type,
            ducklake_metadata_prefix=self.ducklake_metadata_prefix(database),
        )
