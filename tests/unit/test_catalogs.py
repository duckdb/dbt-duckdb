from dataclasses import fields
import unittest
from unittest import mock

from dbt_common.exceptions import DbtRuntimeError
from packaging.version import Version

from dbt.adapters.duckdb.catalogs import CatalogCapabilities
from dbt.adapters.duckdb.catalogs import CatalogResolver
from dbt.adapters.duckdb.catalogs import ResolvedCatalogCapabilities
from dbt.adapters.duckdb.credentials import Attachment
from dbt.adapters.duckdb.credentials import DuckDBCredentials


def _make_resolver(
    creds: DuckDBCredentials,
    *,
    execute=None,
    connection=None,
    duckdb_version: str = "2.0.1",
):
    execute_mock = execute if execute is not None else mock.MagicMock(return_value=(None, []))
    version_mock = mock.MagicMock(return_value=Version(duckdb_version))
    resolver = CatalogResolver(
        creds,
        execute=execute_mock,
        get_connection=lambda: connection,
        get_duckdb_version=version_mock,
        quote=lambda ident: '"' + ident.replace('"', '""') + '"',
    )
    return resolver, execute_mock, version_mock


class TestCatalogResolverLazinessAndEdgeCases(unittest.TestCase):
    def test_profile_only_facts_do_not_query_database_or_version(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[
                Attachment(
                    path="ducklake:sqlite:meta.sqlite",
                    alias="lake",
                    capabilities=CatalogCapabilities(uses_remote_temp_schema=True),
                ),
                Attachment(path="md:analytics", alias="md_cat"),
            ],
        )
        conn = mock.MagicMock(transaction_open=False)
        resolver, execute_mock, version_mock = _make_resolver(creds, connection=conn)

        lake_caps = resolver.capabilities("lake")
        self.assertTrue(lake_caps.is_ducklake)
        self.assertFalse(lake_caps.supports_rename)
        self.assertFalse(lake_caps.supports_drop_cascade)
        self.assertTrue(lake_caps.supports_transactions)
        self.assertFalse(lake_caps.native_partitioned_by)
        self.assertTrue(lake_caps.uses_remote_temp_schema)
        self.assertEqual(lake_caps.ducklake_metadata_prefix, '"__ducklake_metadata_lake"')

        md_caps = resolver.capabilities("md_cat")
        self.assertFalse(md_caps.is_ducklake)
        self.assertTrue(md_caps.uses_remote_temp_schema)

        execute_mock.assert_not_called()
        version_mock.assert_not_called()

    def test_explicit_capability_overrides_do_not_query_database(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[
                Attachment(
                    path="host=localhost dbname=pg",
                    type="postgres",
                    alias="pg",
                    capabilities=CatalogCapabilities(
                        supports_rename=False,
                        supports_drop_cascade=False,
                        supports_transactions=False,
                        supports_foreign_keys=True,
                        rebuild_indexes_on_alter=True,
                        native_partitioned_by=True,
                    ),
                )
            ],
        )
        conn = mock.MagicMock(transaction_open=False)
        resolver, execute_mock, version_mock = _make_resolver(creds, connection=conn)

        caps = resolver.capabilities("pg")
        self.assertFalse(caps.supports_rename)
        self.assertFalse(caps.supports_drop_cascade)
        self.assertFalse(caps.supports_transactions)
        self.assertTrue(caps.supports_foreign_keys)
        self.assertTrue(caps.rebuild_indexes_on_alter)
        self.assertTrue(caps.native_partitioned_by)
        execute_mock.assert_not_called()
        version_mock.assert_not_called()

    def test_version_queried_only_for_ducklake_workarounds_with_connection(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[Attachment(path="ducklake:sqlite:meta.sqlite", alias="lake")],
        )
        conn = mock.MagicMock(transaction_open=False)
        resolver, execute_mock, version_mock = _make_resolver(
            creds, connection=conn, duckdb_version="1.5.2"
        )

        caps = resolver.capabilities("lake")
        self.assertTrue(caps.is_ducklake)
        version_mock.assert_not_called()

        self.assertTrue(caps.use_ducklake_table_workarounds)
        version_mock.assert_called_once()
        execute_mock.assert_not_called()

    def test_connectionless_execution_falls_back_cleanly(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[Attachment(path="ducklake:sqlite:meta.sqlite", alias="lake")],
        )
        resolver, execute_mock, version_mock = _make_resolver(
            creds,
            execute=mock.MagicMock(side_effect=DbtRuntimeError("no connection")),
            connection=None,
            duckdb_version="1.5.2",
        )

        lake_caps = resolver.capabilities("lake")
        self.assertTrue(lake_caps.is_ducklake)
        self.assertFalse(lake_caps.uses_remote_temp_schema)
        self.assertFalse(lake_caps.use_ducklake_table_workarounds)
        self.assertEqual(lake_caps.ducklake_metadata_prefix, '"__ducklake_metadata_lake"')
        execute_mock.assert_not_called()
        version_mock.assert_not_called()

        # Non-DuckLake relation without connection falls back for staging checks
        mem_caps = resolver.capabilities("memory")
        self.assertFalse(mem_caps.uses_remote_temp_schema)
        execute_mock.assert_not_called()

    def test_ducklake_metadata_prefix_respects_transaction_boundary(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[Attachment(path="ducklake:sqlite:meta.sqlite", alias="lake")],
        )
        conn = mock.MagicMock(transaction_open=False)
        resolver, _, _ = _make_resolver(creds, connection=conn)
        caps = resolver.capabilities("lake")

        self.assertEqual(caps.ducklake_metadata_prefix, '"__ducklake_metadata_lake"')
        conn.transaction_open = True
        self.assertIsNone(caps.ducklake_metadata_prefix)
        conn.transaction_open = False
        self.assertEqual(caps.ducklake_metadata_prefix, '"__ducklake_metadata_lake"')

    def test_catalog_lookup_failure_propagates_for_ddl_but_falls_back_for_staging(self):
        creds = DuckDBCredentials(path=":memory:")
        conn = mock.MagicMock(transaction_open=False)
        execute_mock = mock.MagicMock(side_effect=DbtRuntimeError("catalog query failed"))
        resolver, _, _ = _make_resolver(creds, execute=execute_mock, connection=conn)

        caps = resolver.capabilities("memory")
        self.assertFalse(caps.uses_remote_temp_schema)
        with self.assertRaisesRegex(DbtRuntimeError, "catalog query failed"):
            _ = caps.supports_rename
        with self.assertRaisesRegex(DbtRuntimeError, "catalog query failed"):
            _ = caps.supports_drop_cascade

    def test_version_lookup_failure_returns_false_for_ducklake_workarounds(self):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[Attachment(path="ducklake:sqlite:meta.sqlite", alias="lake")],
        )
        conn = mock.MagicMock(transaction_open=False)
        resolver, _, _ = _make_resolver(creds, connection=conn)
        resolver._get_duckdb_version = mock.MagicMock(
            side_effect=DbtRuntimeError("version failed")
        )

        self.assertFalse(resolver.capabilities("lake").use_ducklake_table_workarounds)

    def test_catalog_type_requeries_on_cache_miss_for_late_attached_db(self):
        creds = DuckDBCredentials(path=":memory:")
        conn = mock.MagicMock(transaction_open=False)
        execute_mock = mock.MagicMock(
            side_effect=[
                (None, [("memory", "duckdb")]),
                (None, [("memory", "duckdb"), ("late_sqlite", "sqlite")]),
            ]
        )
        resolver, _, _ = _make_resolver(creds, execute=execute_mock, connection=conn)

        self.assertEqual(resolver.catalog_type("memory"), "duckdb")
        self.assertEqual(execute_mock.call_count, 1)

        # Late-attached DB wasn't present in the initial snapshot; miss triggers refresh.
        self.assertEqual(resolver.catalog_type("late_sqlite"), "sqlite")
        self.assertEqual(execute_mock.call_count, 2)

        # Subsequent lookups hit the refreshed cache.
        self.assertEqual(resolver.catalog_type("late_sqlite"), "sqlite")
        self.assertEqual(resolver.catalog_type("memory"), "duckdb")
        self.assertEqual(execute_mock.call_count, 2)

    def test_catalog_capabilities_and_resolved_fields_match(self):
        self.assertEqual(
            tuple(f.name for f in fields(CatalogCapabilities)),
            ResolvedCatalogCapabilities._fields,
        )


class TestIcebergCreateOrReplace(unittest.TestCase):
    def _capabilities(self, database, duckdb_version, configured=None):
        creds = DuckDBCredentials(
            path=":memory:",
            attach=[
                Attachment(
                    path="warehouse",
                    type="iceberg",
                    alias="ice",
                    capabilities=CatalogCapabilities(supports_create_or_replace=configured),
                )
            ],
        )
        execute = mock.MagicMock(return_value=(None, [("ice", "iceberg"), ("db", "duckdb")]))
        resolver, _, _ = _make_resolver(creds, execute=execute, duckdb_version=duckdb_version)
        return resolver.capabilities(database)

    def test_default_depends_on_duckdb_version(self):
        for version, expected in [("1.4.4", False), ("2.0.1", False), ("2.0.2", True)]:
            with self.subTest(version=version):
                ice = self._capabilities("ice", version)
                self.assertEqual(ice.supports_create_or_replace, expected)
                self.assertFalse(ice.supports_rename)
                db = self._capabilities("db", version)
                self.assertFalse(db.supports_create_or_replace)
        self.assertFalse(self._capabilities(None, "2.0.2").supports_create_or_replace)

    def test_override_wins_over_version(self):
        for version, configured in [("2.0.1", True), ("2.0.2", False)]:
            with self.subTest(version=version):
                ice = self._capabilities("ice", version, configured)
                self.assertEqual(ice.supports_create_or_replace, configured)
