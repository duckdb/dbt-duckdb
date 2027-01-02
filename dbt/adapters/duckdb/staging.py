import threading
from typing import Any
from typing import Callable
from typing import Mapping
from typing import Optional
from uuid import uuid4

from .constants import DEFAULT_TEMP_SCHEMA_NAME
from .constants import TEMP_SCHEMA_NAME
from dbt.adapters.contracts.relation import Path
from dbt.adapters.events.logging import AdapterLogger


logger = AdapterLogger("DuckDB")


class StagingManager:
    """Manages incremental staging state for remote temp schemas and Python models.

    Keeps per-thread `temp_schema_name` overrides, per-run model UUIDs,
    microbatch `batch_id` path suffixes, and Python incremental staging
    cleanup encapsulated off `DuckDBAdapter`.
    """

    def __init__(
        self,
        *,
        uses_remote_temp_schema: Callable[[Optional[str]], bool],
        create_table_relation: Callable[[Path], Any],
        drop_relation: Callable[[Any], Any],
        rollback_if_open: Callable[[], Any],
        execute: Callable[..., Any],
    ) -> None:
        self._uses_remote_temp_schema = uses_remote_temp_schema
        self._create_table_relation = create_table_relation
        self._drop_relation = drop_relation
        self._rollback_if_open = rollback_if_open
        self._execute = execute
        self._model_uuids: dict[tuple[Optional[str], Optional[str], str], str] = {}
        self._uuid_lock = threading.Lock()
        self._thread_local = threading.local()

    @staticmethod
    def _extract_meta(model: Any) -> Optional[Mapping[str, Any]]:
        if model is None:
            return None
        config = getattr(model, "config", None)
        if config is None and isinstance(model, Mapping):
            config = model.get("config")
        if config is None:
            return None
        meta = getattr(config, "meta", None)
        if meta is None and isinstance(config, Mapping):
            meta = config.get("meta")
        return meta if isinstance(meta, Mapping) else None

    @classmethod
    def temp_schema_name_for_model(cls, model: Any) -> Optional[str]:
        """Return the model's configured `temp_schema_name` override, or None."""
        meta = cls._extract_meta(model)
        if meta is None:
            return None
        value = meta.get(TEMP_SCHEMA_NAME)
        if isinstance(value, str) and value:
            return value
        return None

    def resolve_temp_schema_name(self, model: Any = None) -> str:
        """Resolve the remote temp schema name for a model on the current thread."""
        configured = self.temp_schema_name_for_model(model)
        if configured is not None:
            return configured
        thread_override = getattr(self._thread_local, "temp_schema_name", None)
        if thread_override is not None:
            return thread_override
        return DEFAULT_TEMP_SCHEMA_NAME

    def set_temp_schema_name(self, model: Any) -> str:
        """Record this thread's `temp_schema_name` for the duration of a model run."""
        name = self.temp_schema_name_for_model(model) or DEFAULT_TEMP_SCHEMA_NAME
        self._thread_local.temp_schema_name = name
        return name

    def clear_temp_schema_name(self) -> None:
        self._thread_local.temp_schema_name = None

    @staticmethod
    def batch_id_for_model(model: Any) -> str:
        """Derive the batch_id suffix used to give each microbatch run its own
        remote temp table. Handles both parsed model objects (with `.batch`)
        and serialized Jinja model dicts (with `["batch"]`).
        """
        if model is None:
            return ""
        batch_ctx = getattr(model, "batch", None)
        if batch_ctx is None and isinstance(model, Mapping):
            batch_ctx = model.get("batch")
        if not batch_ctx:
            return ""
        event_time_start = getattr(batch_ctx, "event_time_start", None)
        if event_time_start is None and isinstance(batch_ctx, Mapping):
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

    @staticmethod
    def _relation_components(
        relation_or_model: Any,
        model: Any = None,
    ) -> tuple[Optional[str], Optional[str], str]:
        database = getattr(relation_or_model, "database", None)
        if database is None and isinstance(relation_or_model, Mapping):
            database = relation_or_model.get("database")
        if database is None and model is not None:
            database = getattr(model, "database", None)
            if database is None and isinstance(model, Mapping):
                database = model.get("database")

        schema = getattr(relation_or_model, "schema", None)
        if schema is None and isinstance(relation_or_model, Mapping):
            schema = relation_or_model.get("schema")
        if schema is None and model is not None:
            schema = getattr(model, "schema", None)
            if schema is None and isinstance(model, Mapping):
                schema = model.get("schema")

        identifier = getattr(relation_or_model, "identifier", None)
        if identifier is None and isinstance(relation_or_model, Mapping):
            identifier = (
                relation_or_model.get("identifier")
                or relation_or_model.get("alias")
                or relation_or_model.get("name")
            )
        if identifier is None and model is not None:
            identifier = getattr(model, "identifier", None)
            if identifier is None and isinstance(model, Mapping):
                identifier = model.get("identifier") or model.get("alias") or model.get("name")
        return database, schema, str(identifier)

    def _model_uuid(
        self,
        database: Optional[str],
        schema: Optional[str],
        identifier: str,
    ) -> str:
        key = (database, schema, identifier)
        with self._uuid_lock:
            model_uuid = self._model_uuids.get(key)
            if model_uuid is None:
                model_uuid = str(uuid4()).split("-")[-1]
                self._model_uuids[key] = model_uuid
            return model_uuid

    def remote_temp_relation_path(self, relation_or_model: Any, model: Any = None) -> Path:
        """Build the remote temporary staging table `Path` for a model or relation.

        Remote catalogs that cannot read from local temporary tables when writing
        stage through a regular table in a temporary schema inside the target
        catalog. For microbatch with concurrent batches, each batch gets a
        distinct identifier suffixed with its `batch_id`.
        """
        database, target_schema, identifier = self._relation_components(relation_or_model, model)
        meta_source = model if model is not None else relation_or_model
        temp_schema = self.resolve_temp_schema_name(meta_source)
        batch_id = self.batch_id_for_model(meta_source)
        model_uuid = self._model_uuid(database, target_schema, identifier)
        temp_identifier = f"{identifier}__{model_uuid}"
        if batch_id:
            temp_identifier = f"{temp_identifier}__{batch_id}"
        return Path(
            schema=temp_schema,
            database=database,
            identifier=temp_identifier,
        )

    def clean_up_remote_temp_relation(self, model: Any) -> None:
        if model is None:
            return
        if not self._uses_remote_temp_schema(getattr(model, "database", None)):
            return
        get_materialization = getattr(model, "get_materialization", None)
        if callable(get_materialization) and get_materialization() == "incremental":
            temp_relation = self._create_table_relation(self.remote_temp_relation_path(model))
            self._drop_relation(temp_relation)

    def set_python_staging_relation(self, relation: Any) -> None:
        """Remember the staging relation an incremental Python model is about to
        write. The Python job commits it outside the model's transaction, so
        post_model_hook drops it when the materialization does not get to.
        """
        self._thread_local.python_staging_relation = relation

    def clear_python_staging_relation(self) -> None:
        self._thread_local.python_staging_relation = None

    def drop_python_staging_relation(self) -> bool:
        """Drop any recorded Python staging relation for the current thread.

        Returns whether a staging relation was recorded.
        """
        relation = getattr(self._thread_local, "python_staging_relation", None)
        if relation is None:
            return False
        self._thread_local.python_staging_relation = None
        try:
            # A drop inside the failed transaction would be rolled back with it
            self._rollback_if_open()
            # No CASCADE: an unqualified relation may resolve to a DuckLake catalog
            self._execute(f"drop table if exists {relation}", auto_begin=False)
        except Exception as e:
            # The model's own error is the one to report
            logger.warning(f"Could not drop staging table {relation} after the failed run: {e}")
        return True

    def on_model_start(self, model: Any) -> None:
        self.set_temp_schema_name(model)
        try:
            self.clean_up_remote_temp_relation(model)
        except BaseException:
            self.clear_temp_schema_name()
            raise

    def on_model_end(self, model: Any) -> None:
        # On remote temp staging the recorded relation is the remote temporary table
        if not self.drop_python_staging_relation():
            self.clean_up_remote_temp_relation(model)
