import json
import os
import re
import threading
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from datetime import timezone
from functools import cached_property
from typing import Any
from typing import List
from typing import Optional
from typing import Sequence
from typing import TYPE_CHECKING
from uuid import uuid4

from dbt_common.behavior_flags import BehaviorFlag
from dbt_common.contracts.constraints import ColumnLevelConstraint
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.contracts.constraints import ModelLevelConstraint
from dbt_common.dataclass_schema import dbtClassMixin
from dbt_common.dataclass_schema import ValidationError
from dbt_common.exceptions import CompilationError
from dbt_common.exceptions import DbtDatabaseError
from dbt_common.exceptions import DbtRuntimeError
from dbt_common.utils import encoding as dbt_encoding
from dbt_common.utils import filter_null_values
from packaging.version import Version

from .constants import DEFAULT_TEMP_SCHEMA_NAME
from .constants import DUCKLAKE_ALTER_RENAME_FIX_VERSION
from .constants import FLIGHT_NAME_KEY
from .constants import FLIGHT_SUBMISSION
from .constants import TEMP_SCHEMA_NAME
from dbt.adapters.base import AdapterConfig
from dbt.adapters.base import BaseRelation
from dbt.adapters.base.column import Column as BaseColumn
from dbt.adapters.base.impl import ConstraintSupport
from dbt.adapters.base.meta import available
from dbt.adapters.capability import Capability
from dbt.adapters.capability import CapabilityDict
from dbt.adapters.capability import CapabilitySupport
from dbt.adapters.capability import Support
from dbt.adapters.contracts.connection import AdapterResponse
from dbt.adapters.contracts.relation import ComponentName
from dbt.adapters.contracts.relation import Path
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.duckdb.column import DuckDBColumn
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.adapters.duckdb.credentials import CatalogCapabilities
from dbt.adapters.duckdb.credentials import DEFAULT_CATALOG_CAPABILITIES
from dbt.adapters.duckdb.credentials import resolve_catalog_capabilities
from dbt.adapters.duckdb.credentials import ResolvedCatalogCapabilities
from dbt.adapters.duckdb.relation import DuckDBRelation
from dbt.adapters.duckdb.relation_configs import MaterializedViewTrigger
from dbt.adapters.duckdb.utils import escape_sql_string
from dbt.adapters.duckdb.utils import normalize_options
from dbt.adapters.duckdb.utils import TargetConfig
from dbt.adapters.duckdb.utils import TargetLocation
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.exceptions import IndexConfigError
from dbt.adapters.exceptions import IndexConfigNotDictError
from dbt.adapters.sql import SQLAdapter


if TYPE_CHECKING:
    import agate

logger = AdapterLogger("DuckDB")


@dataclass
class DuckDBIndexConfig(dbtClassMixin):
    columns: List[str]
    unique: bool = False

    def render(self, relation):
        # We append the current timestamp to the index name because otherwise
        # the index will only be created on every other run. See
        # https://github.com/dbt-labs/dbt-core/issues/1945#issuecomment-576714925
        # for an explanation.
        now = datetime.now(timezone.utc).isoformat()
        inputs = self.columns + [
            relation.render(),
            str(self.unique),
            now,
        ]
        string = "_".join(inputs)
        return dbt_encoding.md5(string)

    @classmethod
    def parse(cls, raw_index) -> Optional["DuckDBIndexConfig"]:
        if raw_index is None:
            return None
        try:
            cls.validate(raw_index)
            return cls.from_dict(raw_index)
        except ValidationError as exc:
            raise IndexConfigError(exc)
        except TypeError:
            raise IndexConfigNotDictError(raw_index)


@dataclass
class DuckDBConfig(AdapterConfig):
    indexes: Optional[List[DuckDBIndexConfig]] = None


def _is_false_option(value: Any) -> bool:
    """Whether a write or read option's value turns the option off.

    Rendered options arrive as strings, so a false value can be "False", "false",
    "'false'" or "0", none of which is falsy in Python.
    """
    return str(value).strip("'\" ").lower() in {"false", "0", "f", "no", "n"}


class DuckDBAdapter(SQLAdapter):
    ConnectionManager = DuckDBConnectionManager
    Column = DuckDBColumn
    Relation = DuckDBRelation

    def __init__(self, config: Any, mp_context: Any) -> None:
        super().__init__(config, mp_context)
        self._existing_key_constraints: Optional[
            dict[tuple[str, str, str], set[ConstraintType]]
        ] = None
        self._foreign_key_references: Optional[dict[tuple[str, str], dict[str, set[str]]]] = None
        self._foreign_key_table_names: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        self._catalog_types: Optional[dict[str, str]] = None
        self._ducklake_metadata_fallback_dbs: set[str] = set()
        self._key_constraint_cache_lock = threading.RLock()
        # upstream relation -> (merge materialized_view, its node id), see
        # claim_mv_merge_upstream
        # upstream -> (view, node id, view's database, view's trigger prefix)
        self._mv_merge_claims: dict[str, tuple[str, str, str, str]] = {}
        self._mv_merge_claims_lock = threading.Lock()
        # materialized view trigger prefix -> lock, see _acquire_mv_writer_locks
        self._mv_writer_locks: dict[str, threading.Lock] = {}
        self._mv_writer_locks_lock = threading.Lock()
        # Looked up once per run, see mv_triggers_may_exist
        self._has_duckdb_triggers: Optional[bool] = None
        self._mv_triggers_exist: Optional[bool] = None
        self._mv_trigger_state_lock = threading.RLock()
        # A model's materialization and its post_model_hook run on the same thread
        self._python_staging = threading.local()

    AdapterSpecificConfigs = DuckDBConfig

    _capabilities: CapabilityDict = CapabilityDict(
        {
            Capability.SchemaMetadataByRelations: CapabilitySupport(support=Support.Full),
            Capability.MicrobatchConcurrency: CapabilitySupport(support=Support.Full),
        }
    )

    CONSTRAINT_SUPPORT = {
        ConstraintType.check: ConstraintSupport.ENFORCED,
        ConstraintType.not_null: ConstraintSupport.ENFORCED,
        ConstraintType.unique: ConstraintSupport.ENFORCED,
        ConstraintType.primary_key: ConstraintSupport.ENFORCED,
        ConstraintType.foreign_key: ConstraintSupport.ENFORCED,
    }

    @property
    def _behavior_flags(self) -> List[BehaviorFlag]:
        return [
            {
                "name": "duckdb_float_as_double",
                "default": False,
                "source": "dbt-duckdb",
                "description": (
                    "DuckDB's FLOAT is a 4-byte single-precision type, while Postgres, "
                    "Snowflake and BigQuery treat `float` as 8-byte double precision. With "
                    "`duckdb_float_as_double` turned off, `dbt.type_float()` and seed "
                    "`column_types` declared as `float` create 4-byte FLOAT columns, which "
                    "lose precision (19.99 is stored as 19.989999771118164). With the flag "
                    "on they create DOUBLE columns, and existing FLOAT columns change on "
                    "their next full rebuild. Model contracts that declare `data_type: float` "
                    "for such a column need `data_type: double` once the flag is on."
                ),
                "docs_url": "https://github.com/duckdb/dbt-duckdb#behavior-flags",
            }
        ]

    # can be overridden via the model config metadata
    _temp_schema_name = DEFAULT_TEMP_SCHEMA_NAME
    _temp_schema_model_uuid: dict[str, str] = defaultdict(lambda: str(uuid4()).split("-")[-1])

    @classmethod
    def date_function(cls) -> str:
        return "now()"

    @classmethod
    def is_cancelable(cls) -> bool:
        return DuckDBConnectionManager.env().is_cancelable()

    def debug_query(self):
        self.execute("select 1 as id")

    def expand_column_types(self, goal, current):
        # DuckDB has no VARCHAR(N) length constraint, so DuckDBColumn.can_expand_to is
        # always False (string_size() returns 256 for every string column). The base
        # implementation's get_columns_in_relation lookups are pure overhead -- and can
        # be extremely slow against attached catalogs (e.g. DuckLake on Postgres) where
        # an unfiltered information_schema.columns scan triggers a full metastore load.
        return

    def _make_match_kwargs(self, database: str, schema: str, identifier: str) -> dict[str, str]:
        # The base implementation lower-cases the parts that are not quoted, as Postgres
        # folds unquoted names to lower case. DuckDB keeps the case of unquoted names
        # (`create table MODEL` creates "MODEL"), so folding them here makes the next
        # run's lookup of a mixed-case model, schema or database fail with an
        # approximate-match error against the relation it created.
        return filter_null_values(
            {"database": database, "schema": schema, "identifier": identifier}
        )

    def _make_match(
        self,
        relations_list: List[BaseRelation],
        database: str,
        schema: str,
        identifier: str,
    ) -> List[BaseRelation]:
        # DuckDB resolves an unquoted name whatever its case, and a schema or table that
        # already exists keeps the case it was created with, so an unquoted part matches
        # a listed relation whatever its case. Quoted parts are compared as dbt does.
        search = self._make_match_kwargs(database, schema, identifier)
        unquoted = [part for part in search if self.config.quoting.get(part) is False]
        matches = []
        for relation in relations_list:
            relation_search = dict(search)
            for part in unquoted:
                stored = relation.path.get_part(ComponentName(part))
                if stored is not None and stored.lower() == search[part].lower():
                    relation_search[part] = stored
            if relation.matches(**relation_search):
                matches.append(relation)
        return matches

    def get_columns_in_relation(self, relation: BaseRelation) -> List[BaseColumn]:
        # DESCRIBE (see issue #762) raises on a missing relation; preserve the old
        # information_schema behavior of returning [] for callers that probe existence.
        try:
            return super().get_columns_in_relation(relation)
        except DbtRuntimeError as e:
            if "does not exist" in str(e).lower():
                return []
            raise

    @staticmethod
    def _is_ducklake_metadata_fallback_error(exc: Exception) -> bool:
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

    def list_relations_without_caching(
        self,
        schema_relation: BaseRelation,
    ) -> List[BaseRelation]:
        # Capture fast-path eligibility before running the query so that if
        # another thread disables the fast path concurrently, this call still
        # knows it used the metadata catalog and retries on the fallback path.
        used_ducklake_fast_path = self.ducklake_metadata_prefix(schema_relation) is not None
        try:
            return super().list_relations_without_caching(schema_relation)
        except DbtRuntimeError as e:
            if (
                schema_relation.database
                and used_ducklake_fast_path
                and self._is_ducklake_metadata_fallback_error(e)
            ):
                logger.debug(
                    f"DuckLake metadata catalog query failed for {schema_relation.database} "
                    f"({e}); falling back to duckdb_tables()/duckdb_views()"
                )
                with self._key_constraint_cache_lock:
                    self._ducklake_metadata_fallback_dbs.add(schema_relation.database.casefold())
                return super().list_relations_without_caching(schema_relation)
            raise

    @available
    def parse_index(self, raw_index: Any) -> Optional[DuckDBIndexConfig]:
        return DuckDBIndexConfig.parse(raw_index)

    @available
    def is_motherduck(self):
        return self.config.credentials.is_motherduck

    @available
    def disable_transactions(self):
        return self.config.credentials.disable_transactions

    @available
    def escape_sql_string(self, value: Any) -> str:
        return escape_sql_string(value)

    @available
    def ensure_transaction(self) -> None:
        """Open a transaction on this thread's connection if one is not already open.

        Replacing a table in place (drop, then create under the same name) is only
        safe inside a transaction: if the build fails, the rollback restores the old
        table. This opens one even when disable_transactions is set, with a warning; the
        materialization's adapter.commit() closes it, and dbt rolls it back if the model fails.
        """
        connection = self.connections.get_thread_connection()
        if not connection.transaction_open:
            if self.disable_transactions():
                DuckDBConnectionManager.warn_once(
                    "disable_transactions is set, but dbt-duckdb uses a transaction to rebuild "
                    "tables with foreign key constraints, and tables that materialized views "
                    "read, in place, so a failed build does not lose the existing table's data."
                )
            self.connections.begin()

    @available
    def is_ducklake(self, relation: DuckDBRelation) -> bool:
        """Check if a relation's database is backed by a ducklake attachment."""
        if not relation or not relation.database:
            return False

        return relation.database.casefold() in self.config.credentials._ducklake_dbs

    @available
    def ducklake_metadata_prefix(self, relation: DuckDBRelation) -> Optional[str]:
        """Return the quoted SQL catalog/schema prefix for a DuckLake database's
        metadata tables, or None when listing should use `duckdb_tables()`/`duckdb_views()`."""
        if not relation or not relation.database:
            return None
        db_key = relation.database.casefold()
        with self._key_constraint_cache_lock:
            if db_key in self._ducklake_metadata_fallback_dbs:
                return None
        connection = self.connections.get_if_exists()
        if connection is not None and connection.transaction_open:
            # Metadata tables only contain committed snapshots; inside an open
            # transaction fall back so uncommitted tables remain visible.
            return None
        target = self.config.credentials.ducklake_metadata_target(relation.database)
        if target is None:
            return None
        catalog, schema = target
        quoted_catalog = self.quote(catalog)
        if schema:
            quoted_schema = self.quote(schema)
            return f"{quoted_catalog}.{quoted_schema}"
        return quoted_catalog

    @available
    def catalog_supports_native_partitioned_by(self, relation: DuckDBRelation) -> bool:
        """Whether this relation's catalog opted in to native PARTITIONED BY."""
        if not relation or not relation.database or self.is_ducklake(relation):
            return False

        return self._resolve_catalog_capabilities(relation.database).native_partitioned_by

    @available
    def use_ducklake_table_workarounds(self, relation: DuckDBRelation) -> bool:
        """Return whether pre-1.5.3 DuckLake table workarounds are required."""
        return self.is_ducklake(relation) and self.duckdb_version < Version(
            DUCKLAKE_ALTER_RENAME_FIX_VERSION
        )

    @available
    def catalog_supports_rename(self, relation: DuckDBRelation) -> bool:
        """Whether tables in the relation's catalog can be renamed into place during
        a rebuild; catalogs that cannot are rebuilt in place instead."""
        return self._resolve_catalog_capabilities(
            relation.database if relation else None
        ).supports_rename

    @available
    def catalog_supports_drop_cascade(self, relation: DuckDBRelation) -> bool:
        """Whether DROP ... CASCADE is accepted by the relation's catalog."""
        return self._resolve_catalog_capabilities(
            relation.database if relation else None
        ).supports_drop_cascade

    @available
    def catalog_supports_transactions(self, relation: DuckDBRelation) -> bool:
        """Whether DDL in the relation's catalog can run inside explicit transactions."""
        return self._resolve_catalog_capabilities(
            relation.database if relation else None
        ).supports_transactions

    @available
    def catalog_rebuilds_indexes_on_alter(self, relation: DuckDBRelation) -> bool:
        """Whether indexes must be dropped and recreated around ALTER TABLE column
        changes in the relation's catalog."""
        return self._resolve_catalog_capabilities(
            relation.database if relation else None
        ).rebuild_indexes_on_alter

    @available
    def supports_triggers(self) -> bool:
        """Whether DuckDB has triggers, which arrived in 2.0 together with duckdb_triggers()."""
        with self._mv_trigger_state_lock:
            if self._has_duckdb_triggers is None:
                # Looks the function up rather than calling it, since a failed query would
                # abort the caller's transaction.
                _, cursor = self.connections.add_select_query(
                    "SELECT count(*) FROM duckdb_functions() "
                    "WHERE function_name = 'duckdb_triggers'"
                )
                rows = cursor.fetchall()
                self._has_duckdb_triggers = bool(rows and rows[0][0])
            return self._has_duckdb_triggers

    @available
    def mv_triggers_may_exist(self) -> bool:
        """Whether any materialized_view trigger can exist in this run: one existed when the
        run first asked, or the run has since created one. Projects without materialized
        views then skip every duckdb_triggers() lookup."""
        with self._mv_trigger_state_lock:
            if self._mv_triggers_exist is None:
                if not self.supports_triggers():
                    self._mv_triggers_exist = False
                else:
                    # Also matches the pre-release dbt_mv__ names. duckdb_triggers() walks
                    # every attached catalog, so this runs once rather than per relation.
                    _, cursor = self.connections.add_select_query(
                        "SELECT 1 FROM duckdb_triggers() "
                        "WHERE starts_with(trigger_name, 'dbt_mv') LIMIT 1"
                    )
                    self._mv_triggers_exist = bool(cursor.fetchall())
            return self._mv_triggers_exist

    @available
    def note_mv_triggers_created(self) -> str:
        """Called while rendering CREATE TRIGGER, before it runs, so later lookups in this run
        query duckdb_triggers() again."""
        with self._mv_trigger_state_lock:
            self._mv_triggers_exist = True
        return ""

    @available
    def require_triggers(self, feature: str) -> None:
        if not self.supports_triggers():
            raise DbtRuntimeError(
                f"{feature} requires DuckDB >= 2.0, which added CREATE TRIGGER "
                "and duckdb_triggers()."
            )

    @available
    def claim_mv_merge_upstreams(
        self,
        upstreams: list[str],
        materialized_view: str,
        node_id: str = "",
        database: str = "",
        trigger_prefix: str = "",
    ) -> Optional[list[str]]:
        """Claim all of a merge view's upstreams for this run, or none of them: returns
        [upstream, holder] for the first one another view holds, else None. Concurrent
        builds can't see each other's uncommitted triggers, so the threads coordinate here.
        When the claiming model finishes, the claim is kept if the view's MERGE triggers
        were committed, else released (see _release_mv_merge_claims)."""
        with self._mv_merge_claims_lock:
            for upstream in sorted(upstreams):
                holder = self._mv_merge_claims.get(upstream)
                if holder and holder[0] != materialized_view:
                    return [upstream, holder[0]]
            for upstream in upstreams:
                self._mv_merge_claims[upstream] = (
                    materialized_view,
                    node_id,
                    database,
                    trigger_prefix,
                )
        return None

    @available
    def deferral_args(self) -> dict[str, bool]:
        """--defer and --favor-state, which Jinja's `flags` doesn't expose. A materialized
        view mirrors ref()'s deferral for upstreams it reaches through ephemeral models."""
        args = getattr(self.config, "args", None)
        return {
            "defer": bool(getattr(args, "defer", False)),
            "favor_state": bool(getattr(args, "favor_state", False)),
        }

    def _release_mv_merge_claims(self, node_id: str) -> None:
        """Release the model's claims if it failed, keep them if its MERGE triggers were
        committed. A view built later in the run can have a transaction snapshot from
        before that commit, so its catalog check would miss these triggers; the claim
        still refuses it."""
        with self._mv_merge_claims_lock:
            held = [(u, c) for u, c in self._mv_merge_claims.items() if c[1] == node_id]
        if not held:
            return
        _, _, database, prefix = held[0][1]
        if prefix and self._mv_merge_triggers_committed(database, prefix):
            return
        with self._mv_merge_claims_lock:
            for upstream, claim in held:
                if self._mv_merge_claims.get(upstream) == claim:
                    del self._mv_merge_claims[upstream]

    def _mv_merge_triggers_committed(self, database: str, prefix: str) -> bool:
        """Whether the view with this trigger prefix has MERGE triggers. Runs after the
        model's commit; if the model failed, its triggers are gone or the query fails on
        the aborted transaction, and either way the answer is False."""
        try:
            _, cursor = self.connections.add_select_query(
                "SELECT trigger_name FROM duckdb_triggers() "
                f"WHERE lower(database_name) = lower('{escape_sql_string(database)}') "
                f"AND starts_with(lower(trigger_name), lower('{escape_sql_string(prefix)}'))"
            )
            names = [name for (name,) in cursor.fetchall()]
        except Exception:
            return False
        for name in names:
            trigger = MaterializedViewTrigger.parse(name)
            if trigger and trigger.op == "merge":
                return True
        return False

    def _watching_mv_prefixes(self, model: Any) -> list[str]:
        """The trigger prefixes ('dbt_mv:<schema>:<view>:') of the materialized views whose
        triggers are on this model's table."""
        if not self.mv_triggers_may_exist():
            return []
        try:
            database, schema, identifier = self._relation_components(model)
        except DbtRuntimeError:
            return []
        _, cursor = self.connections.add_select_query(
            "SELECT DISTINCT trigger_name FROM duckdb_triggers() "
            f"WHERE lower(database_name) = lower('{escape_sql_string(database)}') "
            f"AND lower(schema_name) = lower('{escape_sql_string(schema)}') "
            f"AND lower(table_name) = lower('{escape_sql_string(identifier)}') "
            "AND starts_with(trigger_name, 'dbt_mv:')"
        )
        prefixes = set()
        for (name,) in cursor.fetchall():
            trigger = MaterializedViewTrigger.parse(name)
            if trigger:
                prefixes.add(trigger.prefix.lower())
        return sorted(prefixes)

    def _acquire_mv_writer_locks(self, model: Any) -> list[threading.Lock]:
        """A write to a table that materialized views watch rewrites those views' rows in the
        same transaction, so two models writing upstreams of one view in parallel conflict
        ("Conflict on tuple deletion"). Take a lock per watching view, in sorted order so
        two models never wait on each other."""
        if getattr(model, "resource_type", None) in self._non_table_resource_types:
            return []
        prefixes = self._watching_mv_prefixes(model)
        with self._mv_writer_locks_lock:
            locks = [self._mv_writer_locks.setdefault(p, threading.Lock()) for p in prefixes]
        acquired: list[threading.Lock] = []
        try:
            for lock in locks:
                lock.acquire()
                acquired.append(lock)
        except BaseException:
            for lock in reversed(acquired):
                lock.release()
            raise
        return acquired

    @available
    def convert_datetimes_to_strs(self, table: "agate.Table") -> "agate.Table":
        import agate

        result: Any = table
        for column in result.columns:
            if isinstance(column.data_type, agate.DateTime):
                result = result.compute(
                    [
                        (
                            column.name,
                            agate.Formula(agate.Text(), lambda row: str(row[column.name])),
                        )
                    ],
                    replace=True,
                )
        return result

    @available
    def get_seed_file_path(self, model) -> str:
        return os.path.join(model["root_path"], model["original_file_path"])

    @available
    def location_exists(self, location: str) -> bool:
        try:
            self.execute(
                f"select 1 from '{escape_sql_string(location)}' where 1=0",
                auto_begin=False,
                fetch=False,
            )
            return True
        except DbtRuntimeError:
            return False

    @available
    def store_relation(
        self,
        plugin_name: str,
        relation: DuckDBRelation,
        column_list: Sequence[BaseColumn],
        path: str,
        format: str,
        config: Any,
        wrote_sentinel: bool = False,
    ) -> None:
        target_config = TargetConfig(
            relation=relation,
            column_list=column_list,
            config=config,
            location=TargetLocation(path=path, format=format),
            wrote_sentinel=wrote_sentinel,
        )
        DuckDBConnectionManager.env().store_relation(plugin_name, target_config)

    @available
    def external_written_file(self, copy_result: "agate.Table") -> Optional[str]:
        """A file the COPY of an external model wrote, from its return_files result,
        or None when the COPY did not report its files."""
        if "Files" not in copy_result.column_names or not copy_result.rows:
            return None
        files = copy_result.rows[0]["Files"]
        # dbt hands a list value over as a JSON string
        if isinstance(files, str):
            files = json.loads(files)
        return files[0] if files else None

    @available
    def external_store_columns(
        self,
        view_columns: Sequence[BaseColumn],
        written_columns: Sequence[BaseColumn],
        rendered_options: dict,
    ) -> List[BaseColumn]:
        """The columns a plugin gets for an external model read back through a glob.

        The view has the columns of the first file the glob returns, which an older
        run may have written. The list is the view's columns, without the ones a
        file of this run no longer has, followed by the ones it gained. The
        partition columns come from the hive paths and stay as the view has them.
        """
        partition_columns = self._external_partition_columns(rendered_options)
        written = {c.column.lower() for c in written_columns} | partition_columns
        seen = {c.column.lower() for c in view_columns} | partition_columns
        kept = [c for c in view_columns if c.column.lower() in written]
        gained = [c for c in written_columns if c.column.lower() not in seen]
        return kept + gained

    @available
    def external_root(self) -> str:
        return self.config.credentials.external_root

    @available
    def get_binding_char(self):
        return DuckDBConnectionManager.env().get_binding_char()

    # The extension DuckDB appends to each CSV or JSON file it writes with this
    # compression; Parquet files compress internally and keep their extension
    _compression_extensions = {"gzip": ".gz", "zstd": ".zst"}
    _extension_compressions = {ext: name for name, ext in _compression_extensions.items()}

    @available
    def normalize_options(self, options: dict, context: str = "option") -> dict:
        return normalize_options(options, error_cls=CompilationError, context=context)

    @available
    def external_write_options(self, write_location: str, rendered_options: dict) -> str:
        # DuckDB's COPY options are case-insensitive, so normalize the keys in place
        # for the checks below and for the callers that read the options afterwards
        normalized = normalize_options(
            rendered_options, error_cls=CompilationError, context="write option"
        )
        rendered_options.clear()
        rendered_options.update(normalized)

        if "format" not in rendered_options:
            root, ext = os.path.splitext(write_location)
            # DuckDB infers the compression from a trailing .gz/.zst, so the
            # format comes from the extension before it (e.g. "data.csv.gz")
            compression = self._extension_compressions.get(ext.lower())
            if compression:
                ext = os.path.splitext(root)[1]
            ext = ext.lower()
            if ext:
                rendered_options["format"] = ext[1:]
                # DuckDB's own inference is case-sensitive, so "data.CSV.GZ"
                # would otherwise be written uncompressed
                if compression and "compression" not in rendered_options:
                    rendered_options["compression"] = compression
            elif any(k in rendered_options for k in ("delimiter", "delim", "sep")):
                rendered_options["format"] = "csv"
            else:
                rendered_options["format"] = "parquet"

        if str(rendered_options["format"]).lower() == "csv":
            if "header" not in rendered_options:
                rendered_options["header"] = 1

        if "partition_by" in rendered_options:
            v = rendered_options["partition_by"]
            if "," in v and not v.startswith("("):
                rendered_options["partition_by"] = f"({v})"

        ret = []
        for k, v in rendered_options.items():
            # string values are quoted here unless given already quoted, as in
            # options={"null": "'NA'"}; a lone "'" is a value, not a quoted string
            v_str = str(v)
            if k in {
                "delimiter",
                "delim",
                "sep",
                "quote",
                "escape",
                "null",
                "nullstr",
            } and not (len(v_str) >= 2 and v_str[0] == v_str[-1] == "'"):
                ret.append(f"{k} '{escape_sql_string(v_str)}'")
            else:
                ret.append(f"{k} {v}")
        return ", ".join(ret)

    # read option -> the spellings COPY and the readers accept for it
    _date_read_option_aliases = (
        ("dateformat", ("dateformat", "date_format")),
        ("timestampformat", ("timestampformat", "timestamp_format")),
    )
    _csv_read_option_aliases = (
        ("delim", ("delimiter", "delim", "sep")),
        *_date_read_option_aliases,
        ("quote", ("quote",)),
        ("escape", ("escape",)),
    )

    @staticmethod
    def _external_read_defaults(
        write_options: dict,
        read_options: dict,
        option_aliases: tuple[tuple[str, tuple[str, ...]], ...],
    ) -> dict:
        """Reuse the given write options when the reader does not override them."""
        write_options = normalize_options(
            write_options, error_cls=CompilationError, context="write option"
        )
        read_keys = {str(key).lower() for key in read_options}
        defaults = {}
        for read_key, aliases in option_aliases:
            if read_keys.intersection(aliases):
                continue
            value = next((write_options[key] for key in aliases if key in write_options), None)
            if value is None:
                continue
            # COPY options may already be quoted SQL literals.
            value = str(value)
            if len(value) >= 2 and value[0] == value[-1] == "'":
                value = value[1:-1].replace("''", "'")
            defaults[read_key] = escape_sql_string(value)
        return defaults

    @available
    def external_csv_read_defaults(self, write_options: dict, read_options: dict) -> dict:
        """Reuse CSV write options when the reader does not override them."""
        return self._external_read_defaults(
            write_options, read_options, self._csv_read_option_aliases
        )

    @available
    def external_json_read_defaults(self, write_options: dict, read_options: dict) -> dict:
        """Reuse JSON write date and timestamp formats when the reader does not override them."""
        return self._external_read_defaults(
            write_options, read_options, self._date_read_option_aliases
        )

    @available
    def external_csv_null_string(self, rendered_options: dict) -> Optional[str]:
        """The string a CSV external model's NULLs were written as, from its `null`
        (or `nullstr`) write option, or None when they were written as empty fields.

        The CSV sniffer cannot detect this string, so without it the files are read
        back with the string itself in place of each NULL.
        """
        rendered_options = normalize_options(
            rendered_options, error_cls=CompilationError, context="write option"
        )
        value = rendered_options.get("nullstr", rendered_options.get("null"))
        if value is None:
            return None
        value = str(value)
        # a value given already quoted, as in options={"null": "'NA'"}
        if len(value) >= 2 and value[0] == value[-1] == "'":
            value = value[1:-1].replace("''", "'")
        return value or None

    @available
    def external_read_location(self, write_location: str, rendered_options: dict) -> str:
        rendered_options = normalize_options(
            rendered_options, error_cls=CompilationError, context="write option"
        )
        if rendered_options.get("partition_by") or self._external_per_thread_output(
            rendered_options
        ):
            globs = [write_location, "*"]
            if rendered_options.get("partition_by"):
                partition_by = str(rendered_options.get("partition_by"))
                globs.extend(["*"] * len(partition_by.split(",")))
            return "/".join(globs) + self._external_file_extension(rendered_options)
        return write_location

    @available
    def external_csv_read_names(
        self, rendered_options: dict, column_names: Sequence[str]
    ) -> Optional[List[str]]:
        """The column names to read a CSV external model back under when its files
        were written without a header row, or None when they have one.

        Without a header the CSV sniffer names the columns column0, column1, ...
        or, when every column is text, takes the first row as the header. The
        partition columns are not in the files (DuckDB adds them from the hive
        paths), so they are left out of the names, unless write_partition_columns
        wrote them to the files as well.
        """
        rendered_options = normalize_options(
            rendered_options, error_cls=CompilationError, context="write option"
        )
        if not _is_false_option(rendered_options.get("header", True)):
            return None
        if not _is_false_option(rendered_options.get("write_partition_columns", False)):
            return list(column_names)
        partition_columns = self._external_partition_columns(rendered_options)
        return [c for c in column_names if c.lower() not in partition_columns]

    @available
    def external_partition_types(self, rendered_options: dict, columns: Sequence[Any]) -> dict:
        """The partition columns of an external model and the types the model gave them.

        The partition columns are read back from the hive paths and not from the
        files, so without their types DuckDB guesses them from the path text: a
        DECIMAL or BOOLEAN column comes back as VARCHAR and a SMALLINT as BIGINT.
        """
        partition_columns = self._external_partition_columns(rendered_options)
        return {c.column: c.dtype for c in columns if c.column.lower() in partition_columns}

    @available
    def external_upstream_partition_types(
        self,
        rendered_options: dict,
        declared_columns: Optional[dict],
        existing_columns: Optional[Sequence[Any]] = None,
    ) -> dict:
        """The types to read back the partition columns of an upstream external model
        that is not selected, so its SQL is not run and its columns are not known.

        A partition column takes the data_type declared for it in the model's YAML,
        else its type in the view a previous run built for the model (pairs of
        column name and type in existing_columns). A column with neither is left
        out, and DuckDB guesses its type from the hive paths. Types set in the read
        options still win: external_hive_types keeps them.
        """
        partition_columns = self._external_partition_columns(rendered_options)
        if not partition_columns:
            return {}
        declared = {}
        for name, column in (declared_columns or {}).items():
            data_type = column.get("data_type") if isinstance(column, dict) else None
            if data_type:
                declared[str(name).lower()] = (str(name), str(data_type))
        existing = {}
        for row in existing_columns or []:
            if row[0] and row[1]:
                existing[str(row[0]).lower()] = (str(row[0]), str(row[1]))
        partition_types = {}
        for column in sorted(partition_columns):
            found = declared.get(column) or existing.get(column)
            if found:
                partition_types[found[0]] = found[1]
        return partition_types

    @available
    def external_hive_types(self, partition_types: dict, read_options: dict) -> Optional[dict]:
        """The hive_types to read an external model's partition columns back with,
        or None when there are none to pass.

        Types set in the read options (hive_types or hive_types_autocast) are kept.
        DuckDB accepts hive_types alongside hive_partitioning turned on, but rejects
        them when hive_partitioning is turned off.
        """
        if not partition_types:
            return None
        read_options = {k.lower(): v for k, v in read_options.items()}
        if "hive_types" in read_options or "hive_types_autocast" in read_options:
            return None
        if "hive_partitioning" in read_options and _is_false_option(
            read_options["hive_partitioning"]
        ):
            return None
        return partition_types

    @staticmethod
    def _external_partition_columns(rendered_options: dict) -> set[str]:
        """The lower-cased names of the columns in the partition_by write option."""
        rendered_options = {k.lower(): v for k, v in rendered_options.items()}
        partition_by = str(rendered_options.get("partition_by") or "").strip("() ")
        return {c.strip().strip('"').lower() for c in partition_by.split(",") if c.strip()}

    @staticmethod
    def _external_per_thread_output(rendered_options: dict) -> bool:
        """Whether a model that sets per_thread_output is written as a directory of
        files, to be read back through a glob, and not as one file at its location.

        The option's value arrives rendered, as a string, so a false value is
        "False", "false" or "0", none of which is falsy. False is DuckDB's default:
        it writes one file, unless file_size_bytes or row_groups_per_file splits
        the output into a directory of files anyway.
        """
        value = rendered_options.get("per_thread_output")
        if not value:
            return False
        if _is_false_option(value):
            return bool(
                rendered_options.get("file_size_bytes")
                or rendered_options.get("row_groups_per_file")
            )
        return True

    @classmethod
    def _external_file_extension(cls, rendered_options: dict) -> str:
        """The extension of the files a partitioned or per-thread COPY writes."""
        file_format = str(rendered_options.get("format", "parquet")).lower()
        extension = str(rendered_options.get("file_extension") or file_format).lstrip(".")
        if file_format in {"csv", "json"}:
            compression = str(rendered_options.get("compression", "")).strip("'\"").lower()
            suffix = cls._compression_extensions.get(compression, "")
            if suffix and not extension.endswith(suffix):
                extension += suffix
        return "." + extension

    @available
    def warn_once(self, msg: str):
        """Post a warning message once per dbt execution."""
        DuckDBConnectionManager.warn_once(msg)

    @cached_property
    def duckdb_version(self) -> Version:
        """Get the DuckDB version for the current DuckDB connection (cached)."""
        _, cursor = self.connections.add_select_query("SELECT version()")
        # fetchall() drains the result; DuckDB 2.0 rejects register() on a cursor
        # whose result was only partially fetched.
        rows = cursor.fetchall()
        version_string = rows[0][0] if rows else None

        if not version_string:
            raise DbtDatabaseError(
                "Unable to determine DuckDB version: version() query returned no results"
            )

        return Version(version_string)

    @available
    def valid_incremental_strategies(self) -> Sequence[str]:
        """Return valid incremental strategies for the current DuckDB connection."""
        return ["append", "delete+insert", "merge", "microbatch"]

    def commit_if_has_connection(self) -> None:
        """Commit the current transaction only if the connection has one open.

        The connection can legitimately have no open transaction here: Python
        models never issue BEGIN, and DuckDB autocommits statements against
        some attached catalogs (e.g. DuckLake), closing the transaction before
        dbt gets to commit it. Calling commit() in that state raises
        DbtInternalError, which used to be caught and logged with a full
        traceback on every affected node. Check the transaction state up front
        instead, so a normal condition does not produce warning-level noise.
        """
        connection = self.connections.get_if_exists()
        if connection is not None and not connection.transaction_open:
            logger.debug(f'Skipping commit on connection "{connection.name}": no transaction open')
            return
        self.connections.commit_if_has_connection()

    def submit_python_job(self, parsed_model: dict, compiled_code: str) -> AdapterResponse:
        connection = self.connections.get_if_exists()
        if not connection:
            connection = self.connections.get_thread_connection()
        env = DuckDBConnectionManager.env()
        parsed_model = self._resolve_flight_name(env, parsed_model)
        return env.submit_python_job(connection.handle, parsed_model, compiled_code)

    def _resolve_flight_name(self, env, parsed_model: dict) -> dict:
        """Name the MotherDuck Flight for a model, via the overridable macro.
        Macros are only resolvable here, on the adapter, so the name rides along
        in the model dict rather than through the Environment interface.
        """
        submission_method = getattr(env, "submission_method", None)
        if submission_method is None or submission_method(parsed_model) != FLIGHT_SUBMISSION:
            return parsed_model
        name = self.execute_macro("flight_name", kwargs={"parsed_model": parsed_model})
        return {**parsed_model, FLIGHT_NAME_KEY: name}

    def get_rows_different_sql(
        self,
        relation_a: BaseRelation,
        relation_b: BaseRelation,
        column_names: Optional[List[str]] = None,
        except_operator: str = "EXCEPT",
    ) -> str:
        """Generate SQL for a query that returns a single row with a two
        columns: the number of rows that are different between the two
        relations and the number of mismatched rows.

        This method only really exists for test reasons.
        """
        names: List[str]
        if column_names is None:
            columns = self.get_columns_in_relation(relation_a)
            names = sorted((self.quote(c.name) for c in columns))
        else:
            names = sorted((self.quote(n) for n in column_names))
        columns_csv = ", ".join(names)

        sql = COLUMNS_EQUAL_SQL.format(
            columns=columns_csv,
            relation_a=str(relation_a),
            relation_b=str(relation_b),
            except_op=except_operator,
        )
        return sql

    @available.parse(lambda *a, **k: [])
    def get_column_schema_from_query(self, sql: str) -> List[DuckDBColumn]:
        """Get a list of the column names and data types from the given sql.

        :param str sql: The sql to execute.
        :return: List[DuckDBColumn]
        """
        # Taking advantage of yet another amazing DuckDB SQL feature right here: the
        # ability to DESCRIBE a query instead of a relation
        describe_sql = f"DESCRIBE ({sql})"
        _, cursor = self.connections.add_select_query(describe_sql)
        flattened_columns = []
        for row in cursor.fetchall():
            name, dtype = row[0], row[1]
            column = DuckDBColumn(column=name, dtype=dtype)
            flattened_columns.extend(column.flatten())
        return flattened_columns

    @classmethod
    def render_column_constraint(cls, constraint: ColumnLevelConstraint) -> Optional[str]:
        """Render the given constraint as DDL text. Should be overriden by adapters which need custom constraint
        rendering."""
        if constraint.type == ConstraintType.foreign_key:
            if constraint.to and constraint.to_columns:
                constraint_to = cls._constraint_target_without_database(constraint.to)
                return f"references {constraint_to} ({', '.join(constraint.to_columns)})"
            else:
                return f"references {constraint.expression}"
        else:
            return super().render_column_constraint(constraint)

    @classmethod
    def render_model_constraint(cls, constraint: ModelLevelConstraint) -> Optional[str]:
        if (
            constraint.type == ConstraintType.foreign_key
            and constraint.to
            and constraint.to_columns
        ):
            constraint_prefix = f"constraint {constraint.name} " if constraint.name else ""
            column_list = ", ".join(constraint.columns)
            constraint_to = cls._constraint_target_without_database(constraint.to)
            return (
                f"{constraint_prefix}foreign key ({column_list}) references "
                f"{constraint_to} ({', '.join(constraint.to_columns)})"
            )
        return super().render_model_constraint(constraint)

    @staticmethod
    def _constraint_target_without_database(constraint_to: str) -> str:
        # DuckDB does not accept a catalog-qualified foreign key target, even when
        # the target is in the current catalog.
        pieces = constraint_to.split(".")
        if len(pieces) > 2:
            return ".".join(pieces[1:])
        return constraint_to

    def _clean_up_temp_relation_for_incremental(self, config):
        if hasattr(config, "model") and self._catalog_uses_remote_temp_schema(
            config.model.database
        ):
            if "incremental" == config.model.get_materialization():
                # Microbatch gives each batch its own temp table; derive the same
                # batch_id here so this matches the table that was actually created
                # for this batch (see batch_id_for_model / get_temp_relation_path).
                batch_id = self.batch_id_for_model(config.model)
                temp_relation = self.Relation(
                    path=self.get_temp_relation_path(config.model, batch_id),
                    type=RelationType.Table,
                )
                self.drop_relation(temp_relation)

    # Creating or dropping a table with a foreign key also alters the table it
    # references, so DuckDB raises a write-write conflict when two models that share
    # a foreign key relationship are built in concurrent transactions. Models that
    # declare a foreign key, or that a foreign key currently references, take this
    # lock for the whole materialization.
    _foreign_key_lock = threading.Lock()
    _non_table_resource_types = {"test", "unit_test"}

    @staticmethod
    def _key_constraint_types(model: Any) -> set:
        contract = getattr(model, "contract", None)
        if not (contract and contract.enforced):
            return set()
        constraints = list(getattr(model, "constraints", None) or [])
        for column in (getattr(model, "columns", None) or {}).values():
            constraints.extend(column.constraints or [])
        key_types = {ConstraintType.primary_key, ConstraintType.unique, ConstraintType.foreign_key}
        return {constraint.type for constraint in constraints} & key_types

    @staticmethod
    def _relation_components(relation: Any) -> tuple[str, str, str]:
        database = getattr(relation, "database", None)
        schema = getattr(relation, "schema", None)
        identifier = (
            getattr(relation, "identifier", None)
            or getattr(relation, "alias", None)
            or getattr(relation, "name", None)
        )
        if not database or not schema or not identifier:
            raise DbtRuntimeError(
                "Foreign key metadata requires a relation with a database, schema, "
                f"and identifier; got {relation}"
            )
        return str(database), str(schema), str(identifier)

    def _catalog_type(self, database: str) -> Optional[str]:
        with self._key_constraint_cache_lock:
            if self._catalog_types is None:
                _, table = self.execute(
                    "select database_name, type from duckdb_databases()",
                    fetch=True,
                )
                self._catalog_types = {
                    str(row[0]).casefold(): str(row[1]).casefold() for row in table
                }
            return self._catalog_types.get(database.casefold())

    def _catalog_kind(self, database: str) -> Optional[str]:
        # The profile's DuckLake detection wins over the live type: MotherDuck-managed
        # DuckLake catalogs report as "motherduck" in duckdb_databases().
        if database.casefold() in self.config.credentials._ducklake_dbs:
            return "ducklake"
        return self._catalog_type(database)

    def _resolve_catalog_capabilities(
        self, database: Optional[str]
    ) -> ResolvedCatalogCapabilities:
        if not database:
            return DEFAULT_CATALOG_CAPABILITIES
        configured: Optional[CatalogCapabilities] = (
            self.config.credentials._catalog_capabilities.get(database.casefold())
        )
        return resolve_catalog_capabilities(self._catalog_kind(database), configured)

    def _catalog_supports_foreign_keys(self, database: str) -> bool:
        return self._resolve_catalog_capabilities(database).supports_foreign_keys

    @available
    def catalog_supports_foreign_keys(self, database: str) -> bool:
        return self._catalog_supports_foreign_keys(database)

    def _catalog_uses_remote_temp_schema(self, database: str) -> bool:
        if not database:
            return False
        credentials = self.config.credentials
        configured = credentials.configured_uses_remote_temp_schema(database)
        if configured is not None:
            return configured
        # MotherDuck-ness is a profile fact, and it wins over the ducklake
        # kind default for MotherDuck-managed DuckLake catalogs.
        if credentials.is_motherduck_catalog(database):
            return True
        # The catalog-type default queries duckdb_databases(), which needs a
        # live connection; without one (e.g. at compile time, or on a stale
        # closed connection) the profile-based answer above is the best
        # available, so fall back to it instead of failing.
        if self.connections.get_if_exists() is None:
            return False
        try:
            if self._resolve_catalog_capabilities(database).uses_remote_temp_schema:
                return True
            # Remote transports wrapping another format (e.g. a DuckLake catalog
            # behind a Quack server) resolve _catalog_kind() to the inner format
            # for DDL, but still require remote temp staging from the live type.
            return resolve_catalog_capabilities(
                self._catalog_type(database)
            ).uses_remote_temp_schema
        except DbtRuntimeError:
            return False

    @available
    def uses_remote_temp_schema(self, relation: DuckDBRelation) -> bool:
        """Whether incremental staging for this relation must use a remote
        temporary schema instead of a local temporary table.

        Remote catalogs that enforce single-catalog writes (MotherDuck by
        default; other catalogs can opt in with the uses_remote_temp_schema
        capability) cannot INSERT or DELETE into a remote table by reading
        from a local temporary table, so their staging tables are created
        as regular tables in a temporary schema inside the target catalog
        and dropped after the run.
        """
        if not relation or not relation.database:
            return False
        return self._catalog_uses_remote_temp_schema(relation.database)

    @staticmethod
    def _unquote_identifier(raw: str) -> str:
        raw = raw.strip()
        if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
            return raw[1:-1].replace('""', '"')
        return raw

    @classmethod
    def _extract_referenced_table(cls, constraint: Any) -> Optional[str]:
        target = getattr(constraint, "to", None)
        if not isinstance(target, str) or not target.strip():
            expression = getattr(constraint, "expression", None)
            if not isinstance(expression, str) or not expression.strip():
                return None
            expr = expression.strip()
            match = re.search(r"\breferences\s+(.+)", expr, flags=re.IGNORECASE)
            if match:
                expr = match.group(1).strip()
            target = expr.split("(", 1)[0].strip()
        if not target:
            return None
        parts = re.findall(r'"(?:[^"]|"")*"|[^.\s]+', target.strip())
        if not parts:
            return None
        return cls._unquote_identifier(parts[-1])

    @classmethod
    def _declared_foreign_key_targets(cls, model: Any) -> set[str]:
        contract = getattr(model, "contract", None)
        if not (contract and contract.enforced):
            return set()
        constraints = list(getattr(model, "constraints", None) or [])
        for column in (getattr(model, "columns", None) or {}).values():
            constraints.extend(column.constraints or [])
        targets: set[str] = set()
        for constraint in constraints:
            if constraint.type == ConstraintType.foreign_key:
                target = cls._extract_referenced_table(constraint)
                if target:
                    targets.add(target)
        return targets

    def _load_key_constraints(self) -> None:
        if self._existing_key_constraints is not None:
            return
        by_name = {
            "PRIMARY KEY": ConstraintType.primary_key,
            "UNIQUE": ConstraintType.unique,
            "FOREIGN KEY": ConstraintType.foreign_key,
        }
        # duckdb_constraints() walks every attached catalog regardless of WHERE
        # filters, so snapshot all key constraints and FK references once before
        # models run rather than re-scanning mid-run. Constraints added during this
        # run are tracked from each model's declared contract.
        _, table = self.execute(
            """
            select database_name, schema_name, table_name, constraint_type, referenced_table
            from duckdb_constraints()
            where constraint_type in ('PRIMARY KEY', 'UNIQUE', 'FOREIGN KEY')
            """,
            fetch=True,
        )
        constraints_by_relation: dict[tuple[str, str, str], set[ConstraintType]] = defaultdict(set)
        fk_refs: dict[tuple[str, str], dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
        table_names: dict[tuple[str, str], dict[str, str]] = defaultdict(dict)
        for row in table:
            db_key = str(row[0]).casefold()
            schema_key = str(row[1]).casefold()
            table_name = str(row[2])
            table_key = table_name.casefold()
            constraint_type = by_name[row[3]]
            constraints_by_relation[(db_key, schema_key, table_key)].add(constraint_type)
            if constraint_type == ConstraintType.foreign_key and len(row) > 4 and row[4]:
                ref_name = str(row[4])
                ref_key = ref_name.casefold()
                if table_key != ref_key:
                    fk_refs[(db_key, schema_key)][table_key].add(ref_key)
                    table_names[(db_key, schema_key)][table_key] = table_name
                    table_names[(db_key, schema_key)].setdefault(ref_key, ref_name)
        self._existing_key_constraints = constraints_by_relation
        self._foreign_key_references = fk_refs
        self._foreign_key_table_names = table_names

    def _record_declared_foreign_keys(self, model: Any) -> None:
        targets = self._declared_foreign_key_targets(model)
        if not targets:
            return
        database, schema, identifier = self._relation_components(model)
        schema_key = (database.casefold(), schema.casefold())
        table_key = identifier.casefold()
        with self._key_constraint_cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            schema_fks = self._foreign_key_references.setdefault(schema_key, defaultdict(set))
            names = self._foreign_key_table_names[schema_key]
            for target_name in targets:
                target_key = target_name.casefold()
                if table_key != target_key:
                    schema_fks[table_key].add(target_key)
                    names[table_key] = identifier
                    names.setdefault(target_key, target_name)

    def _is_foreign_key_target(self, model: Any) -> bool:
        # Foreign keys cannot cross schemas in DuckDB, so only this schema can hold one
        database, schema, identifier = self._relation_components(model)
        if not self._catalog_supports_foreign_keys(database):
            return False
        schema_key = (database.casefold(), schema.casefold())
        target_key = identifier.casefold()
        with self._key_constraint_cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            fks = self._foreign_key_references.get(schema_key, {})
            return any(target_key in refs for refs in fks.values())

    @available
    def foreign_key_dependents(self, relation: Any) -> list[tuple[str, int, str]]:
        """Return (table_name, depth, referenced_table) rows for all tables that
        directly or transitively reference `relation` via a foreign key, deepest first."""
        database, schema, identifier = self._relation_components(relation)
        if not self._catalog_supports_foreign_keys(database):
            return []
        schema_key = (database.casefold(), schema.casefold())
        target_key = identifier.casefold()
        with self._key_constraint_cache_lock:
            self._load_key_constraints()
            assert self._foreign_key_references is not None
            fks = self._foreign_key_references.get(schema_key, {})
            if not fks:
                return []
            names = self._foreign_key_table_names.get(schema_key, {})
            referenced_by: dict[str, set[str]] = defaultdict(set)
            for table_key, refs in fks.items():
                for ref_key in refs:
                    referenced_by[ref_key].add(table_key)
            depths: dict[str, int] = {}
            stack: list[tuple[str, int, frozenset[str]]] = [
                (dep, 1, frozenset({target_key, dep}))
                for dep in referenced_by.get(target_key, set())
            ]
            while stack:
                table_key, depth, visited = stack.pop()
                if depth <= depths.get(table_key, 0):
                    continue
                depths[table_key] = depth
                for dep in referenced_by.get(table_key, set()):
                    if dep not in visited:
                        stack.append((dep, depth + 1, visited | {dep}))
            rows = [
                (
                    names.get(table_key, table_key),
                    depth,
                    names.get(ref_key, ref_key),
                )
                for table_key, depth in depths.items()
                for ref_key in fks.get(table_key, set())
            ]
            rows.sort(key=lambda row: (-row[1], row[0], row[2]))
            return rows

    def _existing_key_constraint_types(self, relation: Any) -> set:
        database, schema, identifier = self._relation_components(relation)
        if not self._catalog_supports_foreign_keys(database):
            return set()
        relation_key = (database.casefold(), schema.casefold(), identifier.casefold())
        with self._key_constraint_cache_lock:
            self._load_key_constraints()
            assert self._existing_key_constraints is not None
            return set(self._existing_key_constraints.get(relation_key, set()))

    @available
    def existing_key_constraint_types(self, relation: Any) -> list[str]:
        return sorted(item.value for item in self._existing_key_constraint_types(relation))

    def _acquire_foreign_key_lock(self, model: Any) -> bool:
        """Take the foreign key lock if this model needs it, returning whether it does."""
        if getattr(model, "resource_type", None) in self._non_table_resource_types:
            return False
        database, _, _ = self._relation_components(model)
        if not self._catalog_supports_foreign_keys(database):
            # Other catalogs keep their constraints as declared, without our handling
            return False
        types = self._key_constraint_types(model)
        if not types:
            types = self._existing_key_constraint_types(model)
            if not types:
                return False
        self._foreign_key_lock.acquire()
        # Check for references only while holding the lock: a foreign key model being
        # built in another thread records its references while holding the lock.
        try:
            types |= self._existing_key_constraint_types(model)
            self._record_declared_foreign_keys(model)
            if ConstraintType.foreign_key in types or self._is_foreign_key_target(model):
                return True
        except BaseException:
            self._foreign_key_lock.release()
            raise
        self._foreign_key_lock.release()
        return False

    def pre_model_hook(self, config: Any) -> Any:
        """A hook for getting the temp schema name from the model config.
        Cleans up the remote temporary table (on catalogs that stage through
        a remote temporary schema) before running an incremental model, and
        serializes models in foreign key relationships.
        """
        holds_foreign_key_lock = False
        mv_writer_locks: list[threading.Lock] = []
        if hasattr(config, "model"):
            self._temp_schema_name = config.model.config.meta.get(
                TEMP_SCHEMA_NAME, self._temp_schema_name
            )
            self._clean_up_temp_relation_for_incremental(config)
            holds_foreign_key_lock = self._acquire_foreign_key_lock(config.model)
            try:
                mv_writer_locks = self._acquire_mv_writer_locks(config.model)
            except BaseException:
                if holds_foreign_key_lock:
                    self._foreign_key_lock.release()
                raise
        super().pre_model_hook(config)
        return _ModelHookContext(holds_foreign_key_lock, mv_writer_locks)

    @available
    def batch_id_for_model(self, model: Any) -> str:
        """Derive the batch_id suffix used to give each microbatch run its own
        temp table (see get_temp_relation_path). Called both from Python
        (pre/post-model hooks, where `model` exposes `.batch` as an attribute)
        and from the incremental materialization macro (where `model` is the
        serialized node dict), so both attribute and dict access are handled.
        """
        batch_ctx = getattr(model, "batch", None)
        if batch_ctx is None and hasattr(model, "get"):
            batch_ctx = model.get("batch")
        if not batch_ctx:
            return ""
        event_time_start = getattr(batch_ctx, "event_time_start", None)
        if event_time_start is None and hasattr(batch_ctx, "get"):
            event_time_start = batch_ctx.get("event_time_start")
        if not event_time_start:
            return ""
        return (
            str(event_time_start)
            .replace("-", "")
            .replace(":", "")
            .replace(" ", "_")
            .replace("+", "")
        )

    @available
    def get_temp_relation_path(self, model: Any, batch_id: str = ""):
        """This is a workaround to enable incremental models on remote catalogs
        (MotherDuck by default) that cannot read from local temporary tables
        when writing. Instead we use a regular table in a temporary schema
        inside the target catalog, dropped at the end of the incremental
        macro or post-model hook.

        For microbatch with concurrent batches, each batch needs its own temp table.
        The batch_id parameter (derived from batch timestamps) ensures uniqueness.
        """
        # Add a unique identifier for this model (scoped per dbt run)
        _uuid = self._temp_schema_model_uuid[model.identifier]
        identifier = f"{model.identifier}__{_uuid}"
        if batch_id:
            identifier = f"{identifier}__{batch_id}"
        return Path(
            schema=self._temp_schema_name,
            database=model.database,
            identifier=identifier,
        )

    @available
    def set_python_staging_relation(self, relation: DuckDBRelation) -> None:
        """Remember the staging relation an incremental Python model is about to
        write. The Python job commits it outside the model's transaction, so
        post_model_hook drops it when the materialization does not get to.
        """
        self._python_staging.relation = relation

    @available
    def clear_python_staging_relation(self) -> None:
        self._python_staging.relation = None

    def _drop_python_staging_relation(self) -> bool:
        """Returns whether a staging relation was recorded."""
        relation = getattr(self._python_staging, "relation", None)
        if relation is None:
            return False
        self._python_staging.relation = None
        try:
            # A drop inside the failed transaction would be rolled back with it
            self.connections.rollback_if_open()
            # No CASCADE: an unqualified relation may resolve to a DuckLake catalog
            self.execute(f"drop table if exists {relation}", auto_begin=False)
        except Exception as e:
            # The model's own error is the one to report
            logger.warning(f"Could not drop staging table {relation} after the failed run: {e}")
        return True

    def post_model_hook(self, config: Any, context: Any) -> None:
        """A hook for cleaning up the staging table of an incremental model if
        the materialization fails to do so: the one a Python model wrote, and
        the remote temporary table (on catalogs that stage through a remote
        temporary schema).
        """
        try:
            # On remote temp staging the recorded relation is the remote temporary table
            if not self._drop_python_staging_relation():
                self._clean_up_temp_relation_for_incremental(config)
            super().post_model_hook(config, context)
        finally:
            if hasattr(config, "model"):
                self._release_mv_merge_claims(getattr(config.model, "unique_id", ""))
            if isinstance(context, _ModelHookContext):
                for lock in reversed(context.mv_writer_locks):
                    lock.release()
                if context.holds_foreign_key_lock:
                    self._foreign_key_lock.release()


@dataclass
class _ModelHookContext:
    """What pre_model_hook acquired, for post_model_hook to release."""

    holds_foreign_key_lock: bool
    mv_writer_locks: list


# Change `table_a/b` to `table_aaaaa/bbbbb` to avoid duckdb binding issues when relation_a/b
# is called "table_a" or "table_b" in some of the dbt tests
COLUMNS_EQUAL_SQL = """
with diff_count as (
    SELECT
        1 as id,
        COUNT(*) as num_missing FROM (
            (SELECT {columns} FROM {relation_a} {except_op}
             SELECT {columns} FROM {relation_b})
             UNION ALL
            (SELECT {columns} FROM {relation_b} {except_op}
             SELECT {columns} FROM {relation_a})
        ) as a
), table_aaaaa as (
    SELECT COUNT(*) as num_rows FROM {relation_a}
), table_bbbbb as (
    SELECT COUNT(*) as num_rows FROM {relation_b}
), row_count_diff as (
    select
        1 as id,
        table_aaaaa.num_rows - table_bbbbb.num_rows as difference
    from table_aaaaa, table_bbbbb
)
select
    row_count_diff.difference as row_count_difference,
    diff_count.num_missing as num_mismatched
from row_count_diff
join diff_count using (id)
""".strip()
