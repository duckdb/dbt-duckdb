import threading
import unittest
from argparse import Namespace
from unittest import mock

from dbt_common.contracts.constraints import ColumnLevelConstraint
from dbt_common.contracts.constraints import ConstraintType
from dbt_common.contracts.constraints import ModelLevelConstraint
from dbt_common.exceptions import DbtRuntimeError
from dbt.flags import set_from_args
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.duckdb import DuckDBAdapter
from dbt.adapters.duckdb.connections import DuckDBConnectionManager
from dbt.adapters.duckdb.relation import DuckDBRelation
from tests.unit.utils import config_from_parts_or_dicts, mock_connection


class TestDuckDBAdapter(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                }
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "config-version": 2,
        }

        self.config = config_from_parts_or_dicts(project_cfg, profile_cfg, cli_vars={})
        self._adapter = None

    @property
    def adapter(self):
        self.mock_mp_context = mock.MagicMock()
        if self._adapter is None:
            self._adapter = DuckDBAdapter(self.config, self.mock_mp_context)
        return self._adapter

    @mock.patch("dbt.adapters.duckdb.environments.duckdb")
    def test_acquire_connection(self, connector):
        connector.__version__ = "0.1.0"  # dummy placeholder for semver checks
        DuckDBConnectionManager.close_all_connections()
        connection = self.adapter.acquire_connection("dummy")

        connector.connect.assert_not_called()
        connection.handle
        self.assertEqual(connection.state, "open")
        self.assertNotEqual(connection.handle, None)
        connector.connect.assert_called_once()

    def _add_query_opens_transaction(self, disable_transactions):
        profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                    "disable_transactions": disable_transactions,
                }
            },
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
        adapter = DuckDBAdapter(config, mock.MagicMock())
        DuckDBConnectionManager.close_all_connections()
        try:
            with adapter.connection_named("add_query"):
                connection, _ = adapter.connections.add_query("select 1")
                return connection.transaction_open
        finally:
            DuckDBConnectionManager.close_all_connections()

    def test_add_query_begins_a_transaction(self):
        self.assertTrue(self._add_query_opens_transaction(disable_transactions=False))

    def test_add_query_does_not_begin_a_transaction_with_disable_transactions(self):
        self.assertFalse(self._add_query_opens_transaction(disable_transactions=True))

    def test_cancel_open_connections_empty(self):
        self.assertEqual(len(list(self.adapter.cancel_open_connections())), 0)

    def test_cancel_open_connections_main(self):
        key = self.adapter.connections.get_thread_identifier()
        self.adapter.connections.thread_connections[key] = mock_connection("main")
        self.assertEqual(len(list(self.adapter.cancel_open_connections())), 0)

    def test_expand_column_types_is_noop(self):
        # DuckDB has no VARCHAR(N), so the base SQLAdapter.expand_column_types is dead
        # work -- and its unfiltered information_schema.columns lookup can be very slow
        # against attached catalogs (e.g. DuckLake). Verify the override skips it.
        with mock.patch.object(
            self.adapter, "get_columns_in_relation"
        ) as get_cols, mock.patch.object(self.adapter, "alter_column_type") as alter:
            self.assertIsNone(self.adapter.expand_column_types(mock.MagicMock(), mock.MagicMock()))
            get_cols.assert_not_called()
            alter.assert_not_called()

    def test_make_match_ignores_the_case_of_unquoted_parts(self):
        # setUp quotes the schema and not the identifier
        events = DuckDBRelation.create(database="db", schema="Staging", identifier="events")
        self.assertEqual(self.adapter._make_match([events], "db", "Staging", "Events"), [events])
        self.assertEqual(self.adapter._make_match([events], "db", "Staging", "orders"), [])

    def test_existing_key_constraints_are_loaded_once_across_schemas(self):
        foo = DuckDBRelation.create(database="db", schema="bronze", identifier="foo")
        bar = DuckDBRelation.create(database="db", schema="silver", identifier="bar")
        baz = DuckDBRelation.create(database="db", schema="gold", identifier="baz")
        constraints = [
            ("db", "bronze", "foo", "PRIMARY KEY", None),
            ("db", "silver", "bar", "FOREIGN KEY", "parent"),
        ]

        with mock.patch.object(
            self.adapter,
            "execute",
            side_effect=[
                (None, [("db", "duckdb")]),
                (None, constraints),
            ],
        ) as execute:
            self.assertEqual(
                self.adapter._fk_manager.existing_key_constraint_types_set(foo),
                {ConstraintType.primary_key},
            )
            self.assertEqual(
                self.adapter._fk_manager.existing_key_constraint_types_set(bar),
                {ConstraintType.foreign_key},
            )
            self.assertEqual(
                self.adapter._fk_manager.existing_key_constraint_types_set(baz),
                set(),
            )
            self.assertEqual(execute.call_count, 2)

    def test_existing_key_constraints_skip_non_native_catalog(self):
        relation = DuckDBRelation.create(
            database="lake", schema="main", identifier="iceberg_table"
        )
        with mock.patch.object(
            self.adapter,
            "execute",
            return_value=(None, [("lake", "iceberg")]),
        ) as execute:
            self.assertEqual(self.adapter._fk_manager.existing_key_constraint_types_set(relation), set())
            execute.assert_called_once()
            self.assertNotIn("duckdb_constraints()", execute.call_args.args[0])

    def test_foreign_key_lock_skips_tests(self):
        for resource_type in ("test", "unit_test"):
            node = mock.MagicMock()
            node.resource_type = resource_type
            node.database = "db"
            node.schema = "main_dbt_test__audit"
            node.identifier = "not_null_model_id"
            node.contract.enforced = False
            with mock.patch.object(self.adapter, "execute") as execute:
                self.assertFalse(self.adapter._fk_manager.acquire_lock(node))
                execute.assert_not_called()

    def test_existing_key_constraints_handles_quoted_catalog_names(self):
        relation = DuckDBRelation.create(
            database="d'b", schema="s'chema", identifier="t'able"
        )
        with mock.patch.object(
            self.adapter,
            "execute",
            side_effect=[
                (None, [("d'b", "duckdb")]),
                (None, [("d'b", "s'chema", "t'able", "PRIMARY KEY", None)]),
            ],
        ) as execute:
            self.assertEqual(
                self.adapter._fk_manager.existing_key_constraint_types_set(relation),
                {ConstraintType.primary_key},
            )
            self.assertEqual(execute.call_count, 2)

    def test_foreign_key_dependents_uses_cached_snapshot_and_orders_deepest_first(self):
        parent = DuckDBRelation.create(database="db", schema="main", identifier="parent")
        constraints = [
            ("db", "main", "parent", "PRIMARY KEY", None),
            ("db", "main", "child", "FOREIGN KEY", "parent"),
            ("db", "main", "grandchild", "FOREIGN KEY", "child"),
            ("db", "main", "grandchild", "FOREIGN KEY", "parent"),
        ]
        with mock.patch.object(
            self.adapter,
            "execute",
            side_effect=[
                (None, [("db", "duckdb")]),
                (None, constraints),
            ],
        ) as execute:
            self.assertTrue(self.adapter._fk_manager.is_foreign_key_target(parent))
            self.assertEqual(
                self.adapter.foreign_key_dependents(parent),
                [
                    ("grandchild", 2, "child"),
                    ("grandchild", 2, "parent"),
                    ("child", 1, "parent"),
                ],
            )
            self.assertEqual(execute.call_count, 2)

    def test_acquire_foreign_key_lock_records_declared_foreign_keys(self):
        child = mock.MagicMock()
        child.database = "db"
        child.schema = "main"
        child.identifier = "child"
        child.contract.enforced = True
        child.constraints = [
            ModelLevelConstraint(
                type=ConstraintType.foreign_key,
                columns=["parent_id"],
                to='"db"."main"."parent"',
                to_columns=["id"],
            )
        ]
        child.columns = {
            "other_id": mock.MagicMock(
                constraints=[
                    ColumnLevelConstraint(
                        type=ConstraintType.foreign_key,
                        expression='"main"."other" (id)',
                    )
                ]
            )
        }
        parent = DuckDBRelation.create(database="db", schema="main", identifier="parent")
        other = DuckDBRelation.create(database="db", schema="main", identifier="other")

        with mock.patch.object(
            self.adapter,
            "execute",
            side_effect=[
                (None, [("db", "duckdb")]),
                (None, []),
            ],
        ) as execute:
            holds_lock = self.adapter._fk_manager.acquire_lock(child)
            try:
                self.assertTrue(holds_lock)
            finally:
                if holds_lock:
                    self.adapter._fk_manager.release_lock()
            self.assertTrue(self.adapter._fk_manager.is_foreign_key_target(parent))
            self.assertTrue(self.adapter._fk_manager.is_foreign_key_target(other))
            self.assertEqual(
                self.adapter.foreign_key_dependents(parent),
                [("child", 1, "other"), ("child", 1, "parent")],
            )
            self.assertEqual(execute.call_count, 2)

    def test_existing_key_constraints_require_fully_qualified_relation(self):
        relation = DuckDBRelation.create(database="db", identifier="table")
        with self.assertRaisesRegex(DbtRuntimeError, "database, schema, and identifier"):
            self.adapter._fk_manager.existing_key_constraint_types_set(relation)

    def test_key_constraints_skip_lock_on_non_native_catalog(self):
        model = mock.MagicMock()
        model.database = "lake"
        model.schema = "main"
        model.identifier = "model"
        model.contract.enforced = True
        model.constraints = [mock.MagicMock(type=ConstraintType.foreign_key)]
        model.columns = {}

        with mock.patch.object(
            self.adapter,
            "execute",
            return_value=(None, [("lake", "iceberg")]),
        ) as execute:
            self.assertFalse(self.adapter._fk_manager.acquire_lock(model))
            execute.assert_called_once()
            self.assertNotIn("duckdb_constraints()", execute.call_args.args[0])

    def test_render_column_foreign_key_omits_database(self):
        constraint = ColumnLevelConstraint(
            type=ConstraintType.foreign_key,
            to='"database"."schema"."parent"',
            to_columns=["id"],
        )

        rendered = self.adapter.render_column_constraint(constraint)

        self.assertEqual(rendered, 'references "schema"."parent" (id)')

    def test_render_model_foreign_key_omits_database(self):
        constraint = ModelLevelConstraint(
            type=ConstraintType.foreign_key,
            name="child_parent_fk",
            columns=["parent_id", "parent_type"],
            to='"database"."schema"."parent"',
            to_columns=["id", "type"],
        )

        rendered = self.adapter.render_model_constraint(constraint)

        self.assertEqual(
            rendered,
            'constraint child_parent_fk foreign key (parent_id, parent_type) '
            'references "schema"."parent" (id, type)',
        )


class TestDuckDBAdapterWithSecrets(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                    "secrets": [
                        {
                            "type": "s3",
                            "key_id": "abc",
                            "secret": "xyz",
                            "region": "us-west-2"
                        }
                    ]
                }
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "config-version": 2,
        }

        self.config = config_from_parts_or_dicts(project_cfg, profile_cfg, cli_vars={})
        self._adapter = None

    @property
    def adapter(self):
        self.mock_mp_context = mock.MagicMock()
        if self._adapter is None:
            self._adapter = DuckDBAdapter(self.config, self.mock_mp_context)
        return self._adapter

    @mock.patch("dbt.adapters.duckdb.environments.duckdb")
    def test_create_secret(self, connector):
        connector.__version__ = "0.1.0"  # dummy placeholder for semver checks
        DuckDBConnectionManager.close_all_connections()
        connection = self.adapter.acquire_connection("dummy")
        assert connection.handle
        connection._handle._env.conn.execute.assert_called_with(
"""CREATE OR REPLACE SECRET _dbt_secret_1 (
    type s3,
    key_id 'abc',
    secret 'xyz',
    region 'us-west-2'
)""")


class TestDuckDBAdapterIsDucklake(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        self.base_profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                }
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "config-version": 2,
        }

        self.project_cfg = project_cfg
        self.mock_mp_context = mock.MagicMock()

    def _get_adapter(self, profile_cfg):
        config = config_from_parts_or_dicts(self.project_cfg, profile_cfg, cli_vars={})
        return DuckDBAdapter(config, self.mock_mp_context)

    def test_is_ducklake_no_attach_config(self):
        """Test is_ducklake returns False when no attach configuration exists."""
        adapter = self._get_adapter(self.base_profile_cfg)
        relation = DuckDBRelation.create(database="test_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_empty_attach_config(self):
        """Test is_ducklake returns False when attach configuration is empty."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = []
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="test_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_with_ducklake_attachment(self):
        """Test is_ducklake returns True when relation database matches ducklake attachment."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "ducklake_db",
                "path": "ducklake:sqlite:storage/metadata.sqlite"
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="ducklake_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertTrue(result)

    def test_is_ducklake_with_regular_attachment(self):
        """Test is_ducklake returns False when relation database matches non-ducklake attachment."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "regular_db",
                "path": "/path/to/regular.db"
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="regular_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_with_typed_attachment(self):
        """Test is_ducklake returns True for an attachment declared with type: ducklake."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "ducklake_db",
                "path": "/path/to/metadata.ducklake",
                "type": "ducklake",
                "options": {"data_path": "/path/to/data"},
            }
        ]

        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="ducklake_db", schema="test_schema", identifier="test_table")

        self.assertTrue(adapter.catalog_capabilities(relation).is_ducklake)

    def test_is_ducklake_with_mixed_attachments(self):
        """Test is_ducklake correctly identifies ducklake among mixed attachments."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "regular_db",
                "path": "/path/to/regular.db"
            },
            {
                "alias": "ducklake_db",
                "path": "ducklake:sqlite:storage/metadata.sqlite"
            },
            {
                "alias": "another_db",
                "path": "s3://another-bucket/data"
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        
        # Test ducklake database
        ducklake_relation = DuckDBRelation.create(database="ducklake_db", schema="test_schema", identifier="test_table")
        self.assertTrue(adapter.catalog_capabilities(ducklake_relation).is_ducklake)
        
        # Test regular database
        regular_relation = DuckDBRelation.create(database="regular_db", schema="test_schema", identifier="test_table")
        self.assertFalse(adapter.catalog_capabilities(regular_relation).is_ducklake)
        
        # Test another non-ducklake database
        another_relation = DuckDBRelation.create(database="another_db", schema="test_schema", identifier="test_table")
        self.assertFalse(adapter.catalog_capabilities(another_relation).is_ducklake)

    def test_is_ducklake_no_database_on_relation(self):
        """Test is_ducklake returns False when relation has no database."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "ducklake_db",
                "path": "ducklake:sqlite:storage/metadata.sqlite"
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database=None, schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_none_relation(self):
        """Test is_ducklake returns False when relation is None."""
        adapter = self._get_adapter(self.base_profile_cfg)
        
        result = adapter.catalog_capabilities(None).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_attachment_missing_alias(self):
        """Test is_ducklake handles attachments missing alias gracefully."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "path": "ducklake:sqlite:storage/metadata.sqlite"
                # Missing alias
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="test_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_attachment_with_empty_path(self):
        """Test is_ducklake handles attachments with empty path gracefully."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "test_db",
                "path": ""  # Empty path instead of missing path
            }
        ]
        
        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="test_db", schema="test_schema", identifier="test_table")
        
        result = adapter.catalog_capabilities(relation).is_ducklake
        
        self.assertFalse(result)

    def test_is_ducklake_with_type_ducklake(self):
        """Test is_ducklake returns True when attachment type is ducklake even without ducklake: path."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "lk_db",
                "path": "/path/to/regular.db",
                "type": "duckdb",
                "is_ducklake": True
            }
        ]

        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="lk_db", schema="test_schema", identifier="test_table")

        result = adapter.catalog_capabilities(relation).is_ducklake

        self.assertTrue(result)

    def test_is_ducklake_with_type_ducklake_case_insensitive(self):
        """Test is_ducklake handles mixed-case attachment type for ducklake."""
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "lk_db2",
                "path": "ducklake:",
                "type": "duckdb",
            }
        ]

        adapter = self._get_adapter(profile_cfg)
        relation = DuckDBRelation.create(database="lk_db2", schema="test_schema", identifier="test_table")

        result = adapter.catalog_capabilities(relation).is_ducklake
        self.assertTrue(result)


class TestDuckDBAdapterCatalogCapabilities(unittest.TestCase):
    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        self.base_profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                }
            },
            "target": "test",
        }

        project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "config-version": 2,
        }

        self.project_cfg = project_cfg
        self.mock_mp_context = mock.MagicMock()

    def _get_adapter(self, profile_cfg):
        config = config_from_parts_or_dicts(self.project_cfg, profile_cfg, cli_vars={})
        return DuckDBAdapter(config, self.mock_mp_context)

    def _relation(self, database):
        return DuckDBRelation.create(
            database=database, schema="test_schema", identifier="test_table"
        )

    def _assert_capabilities(self, adapter, relation, **expected):
        caps = adapter.catalog_capabilities(relation)
        self.assertEqual(caps.supports_rename, expected["rename"])
        self.assertEqual(caps.supports_drop_cascade, expected["drop_cascade"])
        self.assertEqual(caps.supports_transactions, expected["transactions"])
        self.assertEqual(caps.supports_foreign_keys, expected["foreign_keys"])
        self.assertEqual(caps.rebuild_indexes_on_alter, expected["rebuild_indexes"])

    def test_duckdb_catalog_defaults(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("memory", "duckdb")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("memory"),
                rename=True,
                drop_cascade=True,
                transactions=True,
                foreign_keys=True,
                rebuild_indexes=True,
            )

    def test_ducklake_catalog_defaults_from_profile(self):
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {"alias": "lake", "path": "ducklake:sqlite:storage/metadata.sqlite"}
        ]
        adapter = self._get_adapter(profile_cfg)

        self._assert_capabilities(
            adapter,
            self._relation("lake"),
            rename=False,
            drop_cascade=False,
            transactions=True,
            foreign_keys=False,
            rebuild_indexes=False,
        )

    def test_ducklake_catalog_defaults_from_live_type(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("lake", "ducklake")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("lake"),
                rename=False,
                drop_cascade=False,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )

    def test_athena_catalog_defaults_from_live_type(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        rel = self._relation("ath")
        with (
            mock.patch.object(adapter, "execute", return_value=(None, [("ath", "athena")])),
            mock.patch.object(adapter.connections, "get_if_exists", return_value=mock.Mock()),
        ):
            self._assert_capabilities(
                adapter,
                rel,
                rename=False,
                drop_cascade=False,
                transactions=False,
                foreign_keys=False,
                rebuild_indexes=False,
            )
            caps = adapter.catalog_capabilities(rel)
            self.assertTrue(caps.native_partitioned_by)
            self.assertTrue(caps.uses_remote_temp_schema)

    def test_iceberg_catalog_defaults_from_live_type(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        rel = self._relation("ice")
        with (
            mock.patch.object(adapter, "execute", return_value=(None, [("ice", "iceberg")])),
            mock.patch.object(adapter.connections, "get_if_exists", return_value=mock.Mock()),
        ):
            self._assert_capabilities(
                adapter,
                rel,
                rename=False,
                drop_cascade=False,
                transactions=False,
                foreign_keys=False,
                rebuild_indexes=False,
            )
            caps = adapter.catalog_capabilities(rel)
            self.assertFalse(caps.native_partitioned_by)
            self.assertFalse(caps.uses_remote_temp_schema)

    def test_quack_catalog_defaults_from_live_type(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        rel = self._relation("remote_db")
        with (
            mock.patch.object(adapter, "execute", return_value=(None, [("remote_db", "quack")])),
            mock.patch.object(adapter.connections, "get_if_exists", return_value=mock.Mock()),
        ):
            self._assert_capabilities(
                adapter,
                rel,
                rename=True,
                drop_cascade=True,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )
            caps = adapter.catalog_capabilities(rel)
            self.assertFalse(caps.native_partitioned_by)
            self.assertTrue(caps.uses_remote_temp_schema)

    def test_quack_ducklake_keeps_remote_temp_schema(self):
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "quack_lake",
                "path": "quack:localhost:9498",
                "type": "quack",
                "is_ducklake": True,
            },
            {
                "alias": "quack_lake_opt_out",
                "path": "quack:localhost:9498",
                "type": "quack",
                "is_ducklake": True,
                "capabilities": {"uses_remote_temp_schema": False},
            },
        ]
        adapter = self._get_adapter(profile_cfg)
        lake_rel = self._relation("quack_lake")
        opt_out_rel = self._relation("quack_lake_opt_out")
        with (
            mock.patch.object(
                adapter,
                "execute",
                return_value=(None, [("quack_lake", "quack"), ("quack_lake_opt_out", "quack")]),
            ),
            mock.patch.object(adapter.connections, "get_if_exists", return_value=mock.Mock()),
        ):
            self._assert_capabilities(
                adapter,
                lake_rel,
                rename=False,
                drop_cascade=False,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )
            self.assertTrue(adapter.catalog_capabilities(lake_rel).uses_remote_temp_schema)
            self.assertFalse(adapter.catalog_capabilities(opt_out_rel).uses_remote_temp_schema)

    def test_motherduck_managed_ducklake_hint_wins_over_live_type(self):
        # MotherDuck-managed DuckLake catalogs report as "motherduck" in
        # duckdb_databases(); the is_ducklake profile hint identifies them.
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {"alias": "md_lake", "path": "md:md_lake", "is_ducklake": True}
        ]
        adapter = self._get_adapter(profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("md_lake", "motherduck")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("md_lake"),
                rename=False,
                drop_cascade=False,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )

    def test_other_catalog_type_defaults(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("pg", "postgres")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("pg"),
                rename=True,
                drop_cascade=True,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )

    def test_unknown_catalog_defaults(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        with mock.patch.object(adapter, "execute", return_value=(None, [])):
            self._assert_capabilities(
                adapter,
                self._relation("missing"),
                rename=True,
                drop_cascade=True,
                transactions=True,
                foreign_keys=False,
                rebuild_indexes=False,
            )

    def test_attachment_capability_overrides(self):
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {
                "alias": "ext",
                "path": "host=localhost dbname=ext",
                "type": "postgres",
                "capabilities": {"supports_rename": False, "supports_transactions": False},
            }
        ]
        adapter = self._get_adapter(profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("ext", "postgres")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("ext"),
                rename=False,
                drop_cascade=True,
                transactions=False,
                foreign_keys=False,
                rebuild_indexes=False,
            )

    def test_primary_database_capability_overrides(self):
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["capabilities"] = {"supports_drop_cascade": False}
        adapter = self._get_adapter(profile_cfg)
        with mock.patch.object(
            adapter, "execute", return_value=(None, [("memory", "duckdb")])
        ):
            self._assert_capabilities(
                adapter,
                self._relation("memory"),
                rename=True,
                drop_cascade=False,
                transactions=True,
                foreign_keys=True,
                rebuild_indexes=True,
            )

    def test_capabilities_case_insensitive_database(self):
        profile_cfg = self.base_profile_cfg.copy()
        profile_cfg["outputs"]["test"]["attach"] = [
            {"alias": "Lake", "path": "ducklake:sqlite:storage/metadata.sqlite"}
        ]
        adapter = self._get_adapter(profile_cfg)
        relation = self._relation("LAKE")

        self.assertTrue(adapter.catalog_capabilities(relation).is_ducklake)
        self._assert_capabilities(
            adapter,
            relation,
            rename=False,
            drop_cascade=False,
            transactions=True,
            foreign_keys=False,
            rebuild_indexes=False,
        )

    def test_capabilities_none_relation(self):
        adapter = self._get_adapter(self.base_profile_cfg)

        caps = adapter.catalog_capabilities(None)
        self.assertTrue(caps.supports_rename)
        self.assertTrue(caps.supports_drop_cascade)
        self.assertTrue(caps.supports_transactions)
        self.assertFalse(caps.rebuild_indexes_on_alter)

    def test_capabilities_relation_without_database(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        relation = self._relation(None)

        caps = adapter.catalog_capabilities(relation)
        self.assertTrue(caps.supports_rename)
        self.assertTrue(caps.supports_drop_cascade)
        self.assertTrue(caps.supports_transactions)
        self.assertFalse(caps.rebuild_indexes_on_alter)


class TestUsesRemoteTempSchema(unittest.TestCase):
    """Remote temp staging (#952): MotherDuck catalogs use it by default,
    other catalogs opt in with the uses_remote_temp_schema capability."""

    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})

        self.base_profile_cfg = {
            "outputs": {
                "test": {
                    "type": "duckdb",
                    "path": ":memory:",
                }
            },
            "target": "test",
        }

        self.project_cfg = {
            "name": "X",
            "version": "0.1",
            "profile": "test",
            "project-root": "/tmp/dbt/does-not-exist",
            "quoting": {
                "identifier": False,
                "schema": True,
            },
            "config-version": 2,
        }
        self.mock_mp_context = mock.MagicMock()

    def _get_adapter(self, profile_cfg):
        config = config_from_parts_or_dicts(self.project_cfg, profile_cfg, cli_vars={})
        return DuckDBAdapter(config, self.mock_mp_context)

    def _profile_with_attach(self, attach):
        import copy

        profile_cfg = copy.deepcopy(self.base_profile_cfg)
        profile_cfg["outputs"]["test"]["attach"] = attach
        return profile_cfg

    def _mock_catalog_types(self, adapter, rows):
        # The catalog-type default queries duckdb_databases() over a live
        # connection; stub both the query and the connection check.
        return mock.patch.multiple(
            adapter,
            execute=mock.MagicMock(return_value=(None, rows)),
        ), mock.patch.object(adapter.connections, "get_if_exists", return_value=mock.MagicMock())

    def _relation(self, database):
        return DuckDBRelation.create(database=database, schema="main", identifier="inc_model")

    def test_local_catalog_uses_local_temp_tables(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("memory", "duckdb")])
        with execute_patch, conn_patch:
            self.assertFalse(
                adapter.catalog_capabilities(self._relation("memory")).uses_remote_temp_schema
            )

    def test_motherduck_primary_database_uses_remote_temp_schema(self):
        import copy

        profile_cfg = copy.deepcopy(self.base_profile_cfg)
        profile_cfg["outputs"]["test"]["path"] = "md:my_db"
        adapter = self._get_adapter(profile_cfg)

        # No live connection: the MotherDuck default resolves from the profile.
        self.assertTrue(
            adapter.catalog_capabilities(self._relation("my_db")).uses_remote_temp_schema
        )

    def test_motherduck_attachment_uses_remote_temp_schema(self):
        profile_cfg = self._profile_with_attach([{"alias": "md_cat", "path": "md:analytics"}])
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(
            adapter.catalog_capabilities(self._relation("md_cat")).uses_remote_temp_schema
        )
        # a local relation in the same profile still stages locally
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("memory", "duckdb")])
        with execute_patch, conn_patch:
            self.assertFalse(
                adapter.catalog_capabilities(self._relation("memory")).uses_remote_temp_schema
            )

    def test_attachment_opt_in_uses_remote_temp_schema(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "remote_cat",
                    "path": "/path/to/remote.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(
            adapter.catalog_capabilities(self._relation("remote_cat")).uses_remote_temp_schema
        )

    def test_primary_database_opt_in_via_top_level_capabilities(self):
        import copy

        profile_cfg = copy.deepcopy(self.base_profile_cfg)
        profile_cfg["outputs"]["test"]["capabilities"] = {"uses_remote_temp_schema": True}
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(
            adapter.catalog_capabilities(self._relation("memory")).uses_remote_temp_schema
        )

    def test_motherduck_opt_out_via_capabilities(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "md_cat",
                    "path": "md:analytics",
                    "capabilities": {"uses_remote_temp_schema": False},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertFalse(
            adapter.catalog_capabilities(self._relation("md_cat")).uses_remote_temp_schema
        )

    def test_mixed_case_catalog_name_resolves(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "Remote_Cat",
                    "path": "/path/to/remote.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                },
                {"alias": "MD_Cat", "path": "md:analytics"},
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(
            adapter.catalog_capabilities(self._relation("remote_cat")).uses_remote_temp_schema
        )
        self.assertTrue(
            adapter.catalog_capabilities(self._relation("MD_CAT")).uses_remote_temp_schema
        )

    def test_attachment_without_opt_in_uses_local_temp_tables(self):
        profile_cfg = self._profile_with_attach(
            [{"alias": "remote_cat", "path": "/path/to/remote.duckdb"}]
        )
        adapter = self._get_adapter(profile_cfg)
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("remote_cat", "duckdb")])
        with execute_patch, conn_patch:
            self.assertFalse(
                adapter.catalog_capabilities(self._relation("remote_cat")).uses_remote_temp_schema
            )

    def test_ducklake_catalog_uses_local_temp_tables(self):
        profile_cfg = self._profile_with_attach(
            [{"alias": "lake", "path": "ducklake:sqlite:storage/metadata.sqlite"}]
        )
        adapter = self._get_adapter(profile_cfg)
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("lake", "ducklake")])
        with execute_patch, conn_patch:
            self.assertFalse(
                adapter.catalog_capabilities(self._relation("lake")).uses_remote_temp_schema
            )

    def test_motherduck_managed_ducklake_uses_remote_temp_schema(self):
        # MotherDuck-ness wins over the ducklake kind default: writes still
        # land in MotherDuck, which cannot read from a local temp table.
        profile_cfg = self._profile_with_attach(
            [{"alias": "md_lake", "path": "md:my_lake", "is_ducklake": True}]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(
            adapter.catalog_capabilities(self._relation("md_lake")).uses_remote_temp_schema
        )

    def test_motherduck_catalog_type_uses_remote_temp_schema(self):
        # A MotherDuck catalog attached outside the profile is still
        # recognized by its catalog type.
        adapter = self._get_adapter(self.base_profile_cfg)
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("md_cat", "motherduck")])
        with execute_patch, conn_patch:
            self.assertTrue(
                adapter.catalog_capabilities(self._relation("md_cat")).uses_remote_temp_schema
            )

    def test_relation_without_database(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        relation = DuckDBRelation.create(database=None, schema="main", identifier="inc_model")
        self.assertFalse(adapter.catalog_capabilities(relation).uses_remote_temp_schema)
        self.assertFalse(adapter.catalog_capabilities(None).uses_remote_temp_schema)

    def test_cleanup_drops_remote_temp_relation_for_opted_in_catalog(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "remote_cat",
                    "path": "/path/to/remote.duckdb",
                    "capabilities": {"uses_remote_temp_schema": True},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        class FakeModel:
            database = "remote_cat"
            identifier = "inc_model"

            def get_materialization(self):
                return "incremental"

        config = mock.MagicMock()
        config.model = FakeModel()
        with mock.patch.object(adapter, "drop_relation") as drop:
            adapter._staging.clean_up_remote_temp_relation(config.model)

        drop.assert_called_once()
        dropped = drop.call_args.args[0]
        self.assertEqual(dropped.database, "remote_cat")
        self.assertEqual(dropped.schema, "dbt_temp")
        self.assertTrue(dropped.identifier.startswith("inc_model__"))

    def test_cleanup_skips_local_catalog(self):
        adapter = self._get_adapter(self.base_profile_cfg)

        class FakeModel:
            database = "memory"
            identifier = "inc_model"

            def get_materialization(self):
                return "incremental"

        config = mock.MagicMock()
        config.model = FakeModel()
        execute_patch, conn_patch = self._mock_catalog_types(adapter, [("memory", "duckdb")])
        with execute_patch, conn_patch, mock.patch.object(adapter, "drop_relation") as drop:
            adapter._staging.clean_up_remote_temp_relation(config.model)

        drop.assert_not_called()


class TestPythonStagingRelationCleanup(unittest.TestCase):
    """post_model_hook drops the staging relation an incremental Python model
    recorded, when its materialization failed before dropping it."""

    def setUp(self):
        set_from_args(Namespace(STRICT_MODE=True), {})
        self.adapter = self._adapter()
        self.relation = DuckDBRelation.create(identifier="inc_model__dbt_tmp20260101")

    def _adapter(self, **target):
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

    def _remote_temp_staging(self):
        """An adapter, a model config and the staging relation of that model on
        a catalog that stages through a remote temporary schema."""
        adapter = self._adapter(capabilities={"uses_remote_temp_schema": True})

        class FakeModel:
            database = "memory"
            identifier = "inc_model"

            def get_materialization(self):
                return "incremental"

        config = mock.MagicMock()
        config.model = FakeModel()
        relation = adapter.Relation(
            path=adapter.remote_temp_relation_path(config.model), type=RelationType.Table
        )
        return adapter, config, relation

    def test_hook_drops_only_what_its_own_thread_recorded(self):
        adapter = self.adapter
        adapter.set_python_staging_relation(self.relation)
        calls = mock.Mock()
        with (
            mock.patch.object(adapter.connections, "rollback_if_open", calls.rollback_if_open),
            mock.patch.object(adapter, "execute", calls.execute),
        ):
            other_model = threading.Thread(target=adapter.post_model_hook, args=({}, None))
            other_model.start()
            other_model.join()
            calls.assert_not_called()

            adapter.post_model_hook({}, None)
            self.assertEqual(
                calls.mock_calls,
                [
                    mock.call.rollback_if_open(),
                    mock.call.execute(
                        f"drop table if exists {self.relation}", auto_begin=False
                    ),
                ],
            )

            # the record is gone, as after a run that dropped the table itself
            adapter.post_model_hook({}, None)
            self.assertEqual(len(calls.mock_calls), 2)

    def test_cleared_record_leaves_the_hook_nothing_to_do(self):
        adapter = self.adapter
        adapter.set_python_staging_relation(self.relation)
        adapter.clear_python_staging_relation()
        with (
            mock.patch.object(adapter.connections, "rollback_if_open") as rollback_if_open,
            mock.patch.object(adapter, "execute") as execute,
        ):
            adapter.post_model_hook({}, None)

        rollback_if_open.assert_not_called()
        execute.assert_not_called()

    def test_failed_drop_does_not_replace_the_error_of_the_model(self):
        adapter = self.adapter
        adapter.set_python_staging_relation(self.relation)
        with (
            mock.patch.object(adapter.connections, "rollback_if_open"),
            mock.patch.object(
                adapter, "execute", side_effect=DbtRuntimeError("connection lost")
            ) as execute,
            mock.patch("dbt.adapters.duckdb.staging.logger") as logger,
        ):
            adapter.post_model_hook({}, None)
            adapter.post_model_hook({}, None)

        execute.assert_called_once()
        logger.warning.assert_called_once()
        self.assertIn(str(self.relation), logger.warning.call_args.args[0])
        self.assertIn("connection lost", logger.warning.call_args.args[0])

    def test_recorded_remote_temp_staging_is_dropped_once(self):
        adapter, config, relation = self._remote_temp_staging()
        adapter.set_python_staging_relation(relation)
        with (
            mock.patch.object(adapter.connections, "rollback_if_open"),
            mock.patch.object(adapter, "execute") as execute,
            mock.patch.object(adapter, "drop_relation") as drop_relation,
        ):
            adapter.post_model_hook(config, None)

        execute.assert_called_once_with(f"drop table if exists {relation}", auto_begin=False)
        drop_relation.assert_not_called()

    def test_failed_drop_of_remote_temp_staging_is_not_tried_again(self):
        adapter, config, relation = self._remote_temp_staging()
        adapter.set_python_staging_relation(relation)
        with (
            mock.patch.object(adapter.connections, "rollback_if_open"),
            mock.patch.object(
                adapter, "execute", side_effect=DbtRuntimeError("connection lost")
            ) as execute,
            mock.patch.object(
                adapter, "drop_relation", side_effect=DbtRuntimeError("connection lost")
            ) as drop_relation,
            mock.patch("dbt.adapters.duckdb.staging.logger") as logger,
        ):
            adapter.post_model_hook(config, None)

        execute.assert_called_once()
        drop_relation.assert_not_called()
        logger.warning.assert_called_once()

    def test_hook_still_drops_remote_temp_staging_that_was_not_recorded(self):
        # a SQL model, whose staging relation the hook derives from the config
        adapter, config, relation = self._remote_temp_staging()
        with (
            mock.patch.object(adapter, "execute") as execute,
            mock.patch.object(adapter, "drop_relation") as drop_relation,
        ):
            adapter.post_model_hook(config, None)

        execute.assert_not_called()
        drop_relation.assert_called_once_with(relation)


class TestInitializeDbRemoteTempSchema(unittest.TestCase):
    """initialize_db pre-creates dbt_temp only where remote staging can use it."""

    def _initialize_db(self, creds, conn):
        from dbt.adapters.duckdb.environments import Environment

        with mock.patch("dbt.adapters.duckdb.environments.duckdb.connect", return_value=conn):
            return Environment.initialize_db(creds)

    def test_read_only_motherduck_attachment_gets_no_temp_schema(self):
        from dbt.adapters.duckdb.credentials import DuckDBCredentials

        creds = DuckDBCredentials.from_dict(
            {
                "path": ":memory:",
                "attach": [{"alias": "md_cat", "path": "md:analytics", "read_only": True}],
            }
        )
        conn = mock.MagicMock()

        self.assertIs(self._initialize_db(creds, conn), conn)
        create_schema_calls = [
            call for call in conn.execute.call_args_list if "CREATE SCHEMA" in str(call)
        ]
        self.assertEqual(create_schema_calls, [])

    def test_unwritable_temp_schema_does_not_fail_connection_setup(self):
        # A server-side read-only share (md:sample_data) cannot be detected
        # from the profile; failing to create dbt_temp there must not break
        # connection setup for models that never write to it.
        from dbt.adapters.duckdb.credentials import DuckDBCredentials

        creds = DuckDBCredentials.from_dict({"path": "md:sample_data"})
        conn = mock.MagicMock()

        def execute(sql, *args, **kwargs):
            if "CREATE SCHEMA" in sql:
                raise RuntimeError("read-only database")

        conn.execute.side_effect = execute
        with mock.patch("dbt.adapters.duckdb.environments.logger") as logger:
            self.assertIs(self._initialize_db(creds, conn), conn)
        logger.warning.assert_called_once()


class TestDuckLakeMetadataListing(unittest.TestCase):
    """DuckLake relation listing metadata prefix resolution and fallback."""

    def _make_adapter(self, output_cfg):
        set_from_args(Namespace(STRICT_MODE=True), {})
        profile_cfg = {
            "outputs": {"test": {"type": "duckdb", **output_cfg}},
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

    def test_default_ducklake_metadata_prefix(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [
                    {"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"},
                    {"path": "ducklake:/tmp/special.ducklake", "alias": "My-Lake"},
                ],
            }
        )
        rel = DuckDBRelation.create(database="my_lake", schema="main")
        self.assertEqual(
            adapter.catalog_capabilities(rel).ducklake_metadata_prefix,
            '"__ducklake_metadata_my_lake"',
        )

        special_rel = DuckDBRelation.create(database="My-Lake", schema="main")
        self.assertEqual(
            adapter.catalog_capabilities(special_rel).ducklake_metadata_prefix,
            '"__ducklake_metadata_My-Lake"',
        )

        local_rel = DuckDBRelation.create(database="memory", schema="main")
        self.assertIsNone(adapter.catalog_capabilities(local_rel).ducklake_metadata_prefix)

    def test_custom_metadata_catalog_and_schema(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [
                    {
                        "path": "ducklake:/tmp/lake.ducklake",
                        "alias": "lake_custom",
                        "options": {
                            "METADATA_CATALOG": "'custom_meta'",
                            "metadata_schema": "meta_schema",
                        },
                    }
                ],
            }
        )
        rel = DuckDBRelation.create(database="lake_custom", schema="main")
        self.assertEqual(
            adapter.catalog_capabilities(rel).ducklake_metadata_prefix,
            '"custom_meta"."meta_schema"',
        )

    def test_skips_fast_path_for_time_travel_and_motherduck(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [
                    {
                        "path": "ducklake:/tmp/lake.ducklake",
                        "alias": "lake_snap",
                        "options": {"snapshot_version": 5},
                    },
                    {
                        "path": "ducklake:/tmp/lake2.ducklake",
                        "alias": "lake_time",
                        "options": {"snapshot_time": "2026-01-01 00:00:00"},
                    },
                    {
                        "path": "md:managed_lake",
                        "alias": "managed_lake",
                        "is_ducklake": True,
                    },
                ],
            }
        )
        for db in ("lake_snap", "lake_time", "managed_lake"):
            rel = DuckDBRelation.create(database=db, schema="main")
            self.assertIsNone(adapter.catalog_capabilities(rel).ducklake_metadata_prefix)

    def test_skips_fast_path_inside_open_transaction(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [{"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"}],
            }
        )
        rel = DuckDBRelation.create(database="my_lake", schema="main")
        conn = mock.MagicMock(transaction_open=True)
        with mock.patch.object(adapter.connections, "get_if_exists", return_value=conn):
            self.assertIsNone(adapter.catalog_capabilities(rel).ducklake_metadata_prefix)

    def test_list_relations_falls_back_when_metadata_catalog_missing(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [{"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"}],
            }
        )
        rel = DuckDBRelation.create(database="my_lake", schema="main")
        calls = []

        def fake_execute_macro(macro_name, kwargs=None):
            prefix = adapter.catalog_capabilities(
                kwargs["schema_relation"]
            ).ducklake_metadata_prefix
            calls.append(prefix)
            if prefix is not None:
                raise DbtRuntimeError(
                    'Catalog Error: Table with name "__ducklake_metadata_my_lake.ducklake_table" does not exist'
                )
            return [("my_lake", "orders", "main", "table")]

        with mock.patch.object(adapter, "execute_macro", side_effect=fake_execute_macro):
            relations = adapter.list_relations_without_caching(rel)

        self.assertEqual(calls, ['"__ducklake_metadata_my_lake"', None])
        self.assertEqual(len(relations), 1)
        self.assertEqual(relations[0].identifier, "orders")
        # Subsequent lookups stay on the fallback path without retrying metadata catalog
        self.assertIsNone(adapter.catalog_capabilities(rel).ducklake_metadata_prefix)

    def test_list_relations_reraises_non_catalog_errors(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [{"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"}],
            }
        )
        rel = DuckDBRelation.create(database="my_lake", schema="main")
        with mock.patch.object(
            adapter,
            "execute_macro",
            side_effect=DbtRuntimeError("IO Error: connection reset by peer"),
        ):
            with self.assertRaises(DbtRuntimeError):
                adapter.list_relations_without_caching(rel)
        # Did not permanently disable the fast path on a transient IO error
        self.assertEqual(
            adapter.catalog_capabilities(rel).ducklake_metadata_prefix,
            '"__ducklake_metadata_my_lake"',
        )

    def test_metadata_prefix_escapes_embedded_quotes_once(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [
                    {
                        "path": "ducklake:/tmp/lake.ducklake",
                        "alias": "lake_quoted",
                        "options": {
                            "metadata_catalog": 'a"b',
                            "metadata_schema": 'c"d',
                        },
                    }
                ],
            }
        )
        rel = DuckDBRelation.create(database="lake_quoted", schema="main")
        self.assertEqual(
            adapter.catalog_capabilities(rel).ducklake_metadata_prefix, '"a""b"."c""d"'
        )

    def test_concurrent_list_relations_fallback_both_threads_succeed(self):
        import concurrent.futures
        import threading

        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [{"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"}],
            }
        )
        barrier = threading.Barrier(2)

        def fake_execute_macro(macro_name, kwargs=None):
            schema_rel = kwargs["schema_relation"]
            prefix = adapter.catalog_capabilities(schema_rel).ducklake_metadata_prefix
            if prefix is not None:
                # Synchronize both workers so both enter the fast path before either falls back.
                barrier.wait(timeout=5)
                raise DbtRuntimeError(
                    'Catalog Error: Table with name "__ducklake_metadata_my_lake.ducklake_table" does not exist'
                )
            return [("my_lake", f"tbl_{schema_rel.schema}", schema_rel.schema, "table")]

        rel_a = DuckDBRelation.create(database="my_lake", schema="s1")
        rel_b = DuckDBRelation.create(database="my_lake", schema="s2")
        with mock.patch.object(adapter, "execute_macro", side_effect=fake_execute_macro):
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                fut_a = pool.submit(adapter.list_relations_without_caching, rel_a)
                fut_b = pool.submit(adapter.list_relations_without_caching, rel_b)
                res_a = fut_a.result()
                res_b = fut_b.result()

        self.assertEqual([r.identifier for r in res_a], ["tbl_s1"])
        self.assertEqual([r.identifier for r in res_b], ["tbl_s2"])
        self.assertIsNone(adapter.catalog_capabilities(rel_a).ducklake_metadata_prefix)

    def test_is_ducklake_deprecated_shim(self):
        adapter = self._make_adapter(
            {
                "path": ":memory:",
                "attach": [{"path": "ducklake:/tmp/lake.ducklake", "alias": "my_lake"}],
            }
        )
        lake_rel = DuckDBRelation.create(database="my_lake", schema="main")
        mem_rel = DuckDBRelation.create(database="memory", schema="main")
        with mock.patch("dbt.adapters.duckdb.impl.DuckDBConnectionManager.warn_once") as warn_mock:
            self.assertTrue(adapter.is_ducklake(lake_rel))
            self.assertFalse(adapter.is_ducklake(mem_rel))
            self.assertFalse(adapter.is_ducklake(None))
            self.assertTrue(warn_mock.called)

    def test_materialized_views_returns_singleton_manager(self):
        adapter = self._make_adapter({"path": ":memory:"})
        self.assertIs(adapter.materialized_views(), adapter.materialized_views())
