import threading
import unittest
from argparse import Namespace
from datetime import datetime
from datetime import timezone
from types import SimpleNamespace
from unittest import mock

from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.duckdb import DuckDBAdapter
from dbt.adapters.duckdb.constants import DEFAULT_TEMP_SCHEMA_NAME
from dbt.adapters.duckdb.constants import TEMP_SCHEMA_NAME
from dbt.adapters.duckdb.relation import DuckDBRelation
from dbt.adapters.duckdb.staging import StagingManager
from dbt.flags import set_from_args
from tests.unit.utils import config_from_parts_or_dicts


def _make_adapter(**target) -> DuckDBAdapter:
    profile_cfg = {
        "outputs": {"test": {"type": "duckdb", "path": ":memory:", **target}},
        "target": "test",
    }
    project_cfg = {
        "name": "X",
        "version": "0.1",
        "profile": "test",
        "project-root": "/tmp/dbt/does-not-exist",
        "config-version": 2,
    }
    config = config_from_parts_or_dicts(project_cfg, profile_cfg, cli_vars={})
    return DuckDBAdapter(config, mock.MagicMock())


class _FakeModel:
    def __init__(
        self,
        *,
        database: str = "remote_cat",
        schema: str = "main",
        identifier: str = "inc_model",
        materialization: str = "incremental",
        meta: dict | None = None,
        batch: object | None = None,
        unique_id: str = "model.x.inc_model",
    ) -> None:
        self.database = database
        self.identifier = identifier
        self.schema = schema
        self.unique_id = unique_id
        self._materialization = materialization
        self.config = SimpleNamespace(meta=meta or {})
        self.batch = batch

    def get_materialization(self) -> str:
        return self._materialization


class TestStagingManager(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

    def test_no_mutable_temp_schema_class_attributes_on_adapter(self):
        self.assertFalse(hasattr(DuckDBAdapter, "_temp_schema_name"))
        self.assertFalse(hasattr(DuckDBAdapter, "_temp_schema_model_uuid"))

    def test_model_uuids_are_scoped_per_adapter_instance(self):
        adapter_a = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        adapter_b = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        model = _FakeModel(identifier="shared_model")

        path_a1 = adapter_a.remote_temp_relation_path(model)
        path_a2 = adapter_a.remote_temp_relation_path(model)
        path_b = adapter_b.remote_temp_relation_path(model)

        self.assertEqual(path_a1.identifier, path_a2.identifier)
        self.assertNotEqual(path_a1.identifier, path_b.identifier)

    def test_models_sharing_alias_in_different_schemas_get_distinct_staging_paths(self):
        adapter = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        sales_events = _FakeModel(
            database="remote_cat",
            schema="sales",
            identifier="events",
            unique_id="model.x.sales_events",
        )
        support_events = _FakeModel(
            database="remote_cat",
            schema="support",
            identifier="events",
            unique_id="model.x.support_events",
        )
        other_db_events = _FakeModel(
            database="other_cat",
            schema="sales",
            identifier="events",
            unique_id="model.x.other_sales_events",
        )

        sales_path = adapter.remote_temp_relation_path(sales_events)
        support_path = adapter.remote_temp_relation_path(support_events)
        other_db_path = adapter.remote_temp_relation_path(other_db_events)

        self.assertNotEqual(sales_path.identifier, support_path.identifier)
        self.assertNotEqual(sales_path.identifier, other_db_path.identifier)
        self.assertNotEqual(support_path.identifier, other_db_path.identifier)

        # Jinja dispatch with target_relation matches the parsed model's path
        sales_relation = DuckDBRelation.create(
            database="remote_cat", schema="sales", identifier="events"
        )
        support_relation = DuckDBRelation.create(
            database="remote_cat", schema="support", identifier="events"
        )
        self.assertEqual(
            adapter.remote_temp_relation_path(sales_relation, {"config": {"meta": {}}}),
            sales_path,
        )
        self.assertEqual(
            adapter.remote_temp_relation_path(support_relation, {"config": {"meta": {}}}),
            support_path,
        )

    def test_temp_schema_name_isolated_across_concurrent_threads(self):
        adapter = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        barrier = threading.Barrier(3)
        observed: dict[str, tuple[str, str]] = {}
        errors: list[BaseException] = []

        def run_model(name: str, meta: dict):
            try:
                model = _FakeModel(
                    database="memory",
                    identifier=name,
                    meta=meta,
                    unique_id=f"model.x.{name}",
                )
                config = SimpleNamespace(model=model)
                target_relation = DuckDBRelation.create(
                    database="memory", schema="main", identifier=name
                )
                ctx = adapter.pre_model_hook(config)
                try:
                    # Synchronize so all threads have active pre_model_hook state at once
                    barrier.wait(timeout=5)
                    path_from_relation_only = adapter.remote_temp_relation_path(target_relation)
                    path_from_model_dict = adapter.remote_temp_relation_path(
                        target_relation,
                        {"config": {"meta": meta}},
                    )
                    observed[name] = (
                        path_from_relation_only.schema,
                        path_from_model_dict.schema,
                    )
                    barrier.wait(timeout=5)
                finally:
                    adapter.post_model_hook(config, ctx)
            except BaseException as exc:
                errors.append(exc)

        threads = [
            threading.Thread(
                target=run_model,
                args=("model_a", {TEMP_SCHEMA_NAME: "temp_schema_a"}),
            ),
            threading.Thread(
                target=run_model,
                args=("model_b", {TEMP_SCHEMA_NAME: "temp_schema_b"}),
            ),
            threading.Thread(
                target=run_model,
                args=("model_default", {}),
            ),
        ]
        with (
            mock.patch.object(adapter, "drop_relation"),
            mock.patch.object(adapter._fk_manager, "acquire_lock", return_value=False),
            mock.patch.object(adapter._mv_manager, "_acquire_writer_locks", return_value=[]),
        ):
            for t in threads:
                t.start()
            for t in threads:
                t.join(timeout=10)

        self.assertEqual(errors, [])
        self.assertEqual(observed["model_a"], ("temp_schema_a", "temp_schema_a"))
        self.assertEqual(observed["model_b"], ("temp_schema_b", "temp_schema_b"))
        self.assertEqual(
            observed["model_default"],
            (DEFAULT_TEMP_SCHEMA_NAME, DEFAULT_TEMP_SCHEMA_NAME),
        )

    def test_temp_schema_name_does_not_leak_between_sequential_models(self):
        adapter = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        model_custom = _FakeModel(
            database="memory",
            identifier="m_custom",
            meta={TEMP_SCHEMA_NAME: "custom_temp"},
        )
        model_default = _FakeModel(
            database="memory",
            identifier="m_default",
            meta={},
        )
        target_default = DuckDBRelation.create(
            database="memory", schema="main", identifier="m_default"
        )

        with (
            mock.patch.object(adapter, "drop_relation") as drop,
            mock.patch.object(adapter._fk_manager, "acquire_lock", return_value=False),
            mock.patch.object(adapter._mv_manager, "_acquire_writer_locks", return_value=[]),
        ):
            ctx1 = adapter.pre_model_hook(SimpleNamespace(model=model_custom))
            self.assertEqual(
                adapter.remote_temp_relation_path(model_custom).schema,
                "custom_temp",
            )
            adapter.post_model_hook(SimpleNamespace(model=model_custom), ctx1)

            # After post_model_hook, thread-local override must be cleared
            self.assertEqual(
                adapter.remote_temp_relation_path(target_default).schema,
                DEFAULT_TEMP_SCHEMA_NAME,
            )

            ctx2 = adapter.pre_model_hook(SimpleNamespace(model=model_default))
            self.assertEqual(
                adapter.remote_temp_relation_path(target_default).schema,
                DEFAULT_TEMP_SCHEMA_NAME,
            )
            adapter.post_model_hook(SimpleNamespace(model=model_default), ctx2)

        dropped_schemas = [call.args[0].schema for call in drop.call_args_list]
        self.assertEqual(
            dropped_schemas,
            ["custom_temp", "custom_temp", DEFAULT_TEMP_SCHEMA_NAME, DEFAULT_TEMP_SCHEMA_NAME],
        )

    def test_microbatch_path_generation_for_object_and_dict_models(self):
        adapter = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        event_start = datetime(2025, 1, 2, 3, 4, 5, tzinfo=timezone.utc)
        expected_batch_id = "20250102_0304050000"

        parsed_model = _FakeModel(
            database="remote_cat",
            identifier="mb_model",
            meta={TEMP_SCHEMA_NAME: "mb_temp"},
            batch=SimpleNamespace(event_time_start=event_start),
        )
        target_relation = DuckDBRelation.create(
            database="remote_cat", schema="main", identifier="mb_model"
        )
        jinja_model_dict = {
            "database": "remote_cat",
            "schema": "main",
            "alias": "mb_model",
            "config": {"meta": {TEMP_SCHEMA_NAME: "mb_temp"}},
            "batch": {"event_time_start": str(event_start)},
        }

        path_from_parsed = adapter.remote_temp_relation_path(parsed_model)
        path_from_jinja = adapter.remote_temp_relation_path(target_relation, jinja_model_dict)
        path_from_dict_only = adapter.remote_temp_relation_path(jinja_model_dict)

        self.assertEqual(path_from_parsed, path_from_jinja)
        self.assertEqual(path_from_parsed, path_from_dict_only)
        self.assertEqual(path_from_parsed.database, "remote_cat")
        self.assertEqual(path_from_parsed.schema, "mb_temp")
        self.assertTrue(path_from_parsed.identifier.startswith("mb_model__"))
        self.assertTrue(path_from_parsed.identifier.endswith(f"__{expected_batch_id}"))

    def test_microbatch_concurrent_batches_get_distinct_paths_with_shared_uuid(self):
        adapter = _make_adapter(capabilities={"uses_remote_temp_schema": True})
        batch_1 = _FakeModel(
            database="memory",
            identifier="mb_model",
            batch=SimpleNamespace(event_time_start="2025-01-01 00:00:00+00:00"),
        )
        batch_2 = _FakeModel(
            database="memory",
            identifier="mb_model",
            batch=SimpleNamespace(event_time_start="2025-01-02 00:00:00+00:00"),
        )

        path_1 = adapter.remote_temp_relation_path(batch_1)
        path_2 = adapter.remote_temp_relation_path(batch_2)

        parts_1 = path_1.identifier.split("__")
        parts_2 = path_2.identifier.split("__")
        self.assertEqual(parts_1[0], "mb_model")
        self.assertEqual(parts_2[0], "mb_model")
        self.assertEqual(parts_1[1], parts_2[1])
        self.assertEqual(parts_1[2], "20250101_0000000000")
        self.assertEqual(parts_2[2], "20250102_0000000000")

        with (
            mock.patch.object(adapter, "drop_relation") as drop,
            mock.patch.object(adapter._fk_manager, "acquire_lock", return_value=False),
            mock.patch.object(adapter._mv_manager, "_acquire_writer_locks", return_value=[]),
        ):
            adapter.post_model_hook(SimpleNamespace(model=batch_1), None)
            adapter.post_model_hook(SimpleNamespace(model=batch_2), None)

        dropped_paths = [call.args[0].path for call in drop.call_args_list]
        self.assertEqual(dropped_paths, [path_1, path_2])

    def test_non_microbatch_model_has_no_batch_suffix(self):
        staging = StagingManager(
            uses_remote_temp_schema=lambda db: True,
            create_table_relation=lambda path: path,
            drop_relation=lambda rel: None,
            rollback_if_open=lambda: None,
            execute=lambda *a, **k: None,
        )
        self.assertEqual(staging.batch_id_for_model(None), "")
        self.assertEqual(staging.batch_id_for_model({}), "")
        self.assertEqual(staging.batch_id_for_model({"batch": {}}), "")
        path = staging.remote_temp_relation_path({"database": "db", "alias": "my_model"})
        self.assertEqual(len(path.identifier.split("__")), 2)

    def test_python_staging_cleanup_rolls_back_and_handles_drop_error(self):
        rollback = mock.Mock()
        execute = mock.Mock(side_effect=DbtRuntimeError("boom"))
        drop_relation = mock.Mock()
        staging = StagingManager(
            uses_remote_temp_schema=lambda db: True,
            create_table_relation=lambda path: DuckDBRelation(path=path, type=RelationType.Table),
            drop_relation=drop_relation,
            rollback_if_open=rollback,
            execute=execute,
        )
        rel = DuckDBRelation.create(database="db", schema="dbt_temp", identifier="m__abc")
        staging.set_python_staging_relation(rel)
        with mock.patch("dbt.adapters.duckdb.staging.logger") as logger:
            staging.on_model_end(_FakeModel(database="db", identifier="m"))

        rollback.assert_called_once()
        execute.assert_called_once_with(f"drop table if exists {rel}", auto_begin=False)
        drop_relation.assert_not_called()
        logger.warning.assert_called_once()
