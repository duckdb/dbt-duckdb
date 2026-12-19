import threading
from typing import Any
from typing import Callable
from typing import Optional

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.duckdb.constraints import NON_TABLE_RESOURCE_TYPES
from dbt.adapters.duckdb.constraints import relation_components
from dbt.adapters.duckdb.relation_configs import MaterializedViewTrigger
from dbt.adapters.duckdb.utils import escape_sql_string


class MaterializedViewManager:
    """Manages trigger detection, merge-upstream claims, and writer locks for materialized views."""

    def __init__(self, *, add_select_query: Callable[[str], Any]) -> None:
        self._add_select_query = add_select_query
        # upstream -> (view, node id, view's database, view's trigger prefix)
        self._merge_claims: dict[str, tuple[str, str, str, str]] = {}
        self._merge_claims_lock = threading.Lock()
        # materialized view trigger prefix -> lock
        self._writer_locks: dict[str, threading.Lock] = {}
        self._writer_locks_lock = threading.Lock()
        # Looked up once per run
        self._has_duckdb_triggers: Optional[bool] = None
        self._triggers_exist: Optional[bool] = None
        self._trigger_state_lock = threading.RLock()

    def supports_triggers(self) -> bool:
        """Whether DuckDB has triggers, which arrived in 2.0 together with duckdb_triggers()."""
        with self._trigger_state_lock:
            if self._has_duckdb_triggers is None:
                # Looks the function up rather than calling it, since a failed query would
                # abort the caller's transaction.
                _, cursor = self._add_select_query(
                    "SELECT count(*) FROM duckdb_functions() "
                    "WHERE function_name = 'duckdb_triggers'"
                )
                rows = cursor.fetchall()
                self._has_duckdb_triggers = bool(rows and rows[0][0])
            return self._has_duckdb_triggers

    def triggers_may_exist(self) -> bool:
        """Whether any materialized_view trigger can exist in this run: one existed when the
        run first asked, or the run has since created one. Projects without materialized
        views then skip every duckdb_triggers() lookup."""
        with self._trigger_state_lock:
            if self._triggers_exist is None:
                if not self.supports_triggers():
                    self._triggers_exist = False
                else:
                    # Also matches the pre-release dbt_mv__ names. duckdb_triggers() walks
                    # every attached catalog, so this runs once rather than per relation.
                    _, cursor = self._add_select_query(
                        "SELECT 1 FROM duckdb_triggers() "
                        "WHERE starts_with(trigger_name, 'dbt_mv') LIMIT 1"
                    )
                    self._triggers_exist = bool(cursor.fetchall())
            return self._triggers_exist

    def note_triggers_created(self) -> str:
        """Called while rendering CREATE TRIGGER, before it runs, so later lookups in this run
        query duckdb_triggers() again."""
        with self._trigger_state_lock:
            self._triggers_exist = True
        return ""

    def require_triggers(self, feature: str) -> None:
        if not self.supports_triggers():
            raise DbtRuntimeError(
                f"{feature} requires DuckDB >= 2.0, which added CREATE TRIGGER "
                "and duckdb_triggers()."
            )

    def claim_merge_upstreams(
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
        were committed, else released (see release_merge_claims)."""
        with self._merge_claims_lock:
            for upstream in sorted(upstreams):
                holder = self._merge_claims.get(upstream)
                if holder and holder[0] != materialized_view:
                    return [upstream, holder[0]]
            for upstream in upstreams:
                self._merge_claims[upstream] = (
                    materialized_view,
                    node_id,
                    database,
                    trigger_prefix,
                )
        return None

    def release_merge_claims(self, node_id: str) -> None:
        """Release the model's claims if it failed, keep them if its MERGE triggers were
        committed. A view built later in the run can have a transaction snapshot from
        before that commit, so its catalog check would miss these triggers; the claim
        still refuses it."""
        with self._merge_claims_lock:
            held = [(u, c) for u, c in self._merge_claims.items() if c[1] == node_id]
        if not held:
            return
        _, _, database, prefix = held[0][1]
        if prefix and self._merge_triggers_committed(database, prefix):
            return
        with self._merge_claims_lock:
            for upstream, claim in held:
                if self._merge_claims.get(upstream) == claim:
                    del self._merge_claims[upstream]

    def _merge_triggers_committed(self, database: str, prefix: str) -> bool:
        """Whether the view with this trigger prefix has MERGE triggers. Runs after the
        model's commit; if the model failed, its triggers are gone or the query fails on
        the aborted transaction, and either way the answer is False."""
        try:
            _, cursor = self._add_select_query(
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

    def _watching_prefixes(self, model: Any) -> list[str]:
        """The trigger prefixes ('dbt_mv:<schema>:<view>:') of the materialized views whose
        triggers are on this model's table."""
        if not self.triggers_may_exist():
            return []
        try:
            database, schema, identifier = relation_components(model)
        except DbtRuntimeError:
            return []
        _, cursor = self._add_select_query(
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

    def acquire_writer_locks(self, model: Any) -> list[threading.Lock]:
        """A write to a table that materialized views watch rewrites those views' rows in the
        same transaction, so two models writing upstreams of one view in parallel conflict
        ("Conflict on tuple deletion"). Take a lock per watching view, in sorted order so
        two models never wait on each other."""
        if getattr(model, "resource_type", None) in NON_TABLE_RESOURCE_TYPES:
            return []
        prefixes = self._watching_prefixes(model)
        with self._writer_locks_lock:
            locks = [self._writer_locks.setdefault(p, threading.Lock()) for p in prefixes]
        acquired: list[threading.Lock] = []
        try:
            for lock in locks:
                lock.acquire()
                acquired.append(lock)
        except BaseException:
            self.release_writer_locks(acquired)
            raise
        return acquired

    @staticmethod
    def release_writer_locks(locks: list[threading.Lock]) -> None:
        for lock in reversed(locks):
            lock.release()
