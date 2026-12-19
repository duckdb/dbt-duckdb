import copy
import unittest
from argparse import Namespace
from unittest import mock

from dbt.flags import set_from_args
from dbt.adapters.duckdb import DuckDBAdapter
from dbt.adapters.duckdb.relation import DuckDBRelation
from tests.unit.utils import config_from_parts_or_dicts


class TestCatalogSupportsNativePartitionedBy(unittest.TestCase):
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
        profile_cfg = copy.deepcopy(self.base_profile_cfg)
        profile_cfg["outputs"]["test"]["attach"] = attach
        return profile_cfg

    def _relation(self, database):
        return DuckDBRelation.create(database=database, schema="main", identifier="tbl")

    def _supports(self, adapter, database):
        # Capability resolution reads catalog types through execute; stub it out
        # so the configured overrides are what decide the result.
        with mock.patch.object(adapter, "execute", return_value=(None, [])):
            return adapter.catalog_capabilities(self._relation(database)).native_partitioned_by

    def test_default_catalog_does_not_support_native_partitioned_by(self):
        adapter = self._get_adapter(self.base_profile_cfg)

        self.assertFalse(self._supports(adapter, "memory"))

    def test_primary_database_opt_in(self):
        profile_cfg = copy.deepcopy(self.base_profile_cfg)
        profile_cfg["outputs"]["test"]["path"] = "/tmp/native_cat.duckdb"
        profile_cfg["outputs"]["test"]["capabilities"] = {"native_partitioned_by": True}
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(self._supports(adapter, "native_cat"))
        self.assertFalse(self._supports(adapter, "memory"))

    def test_attachment_opt_in_with_alias(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "iceberg_cat",
                    "path": "warehouse",
                    "type": "iceberg",
                    "options": {"endpoint": "https://catalog.example.com"},
                    "capabilities": {"native_partitioned_by": True},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(self._supports(adapter, "iceberg_cat"))
        self.assertTrue(self._supports(adapter, "ICEBERG_CAT"))

    def test_attachment_opt_in_without_alias_uses_path_derived_name(self):
        profile_cfg = self._profile_with_attach(
            [{"path": "/path/to/iceberg.duckdb", "capabilities": {"native_partitioned_by": True}}]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(self._supports(adapter, "iceberg"))

    def test_attachment_without_opt_in(self):
        profile_cfg = self._profile_with_attach(
            [{"alias": "iceberg_cat", "path": "warehouse", "type": "iceberg"}]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertFalse(self._supports(adapter, "iceberg_cat"))

    def test_attachment_opt_in_false(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "iceberg_cat",
                    "path": "warehouse",
                    "type": "iceberg",
                    "capabilities": {"native_partitioned_by": False},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertFalse(self._supports(adapter, "iceberg_cat"))

    def test_mixed_attachments_only_opted_in_catalog_matches(self):
        profile_cfg = self._profile_with_attach(
            [
                {"alias": "plain_cat", "path": "/path/to/plain.duckdb"},
                {
                    "alias": "iceberg_cat",
                    "path": "warehouse",
                    "type": "iceberg",
                    "options": {"endpoint": "https://catalog.example.com"},
                    "capabilities": {"native_partitioned_by": True},
                },
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertTrue(self._supports(adapter, "iceberg_cat"))
        self.assertFalse(self._supports(adapter, "plain_cat"))

    def test_ducklake_catalog_ignores_native_opt_in(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "lake_cat",
                    "path": "warehouse",
                    "type": "ducklake",
                    "is_ducklake": True,
                    "capabilities": {"native_partitioned_by": True},
                }
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        self.assertFalse(self._supports(adapter, "lake_cat"))

    def test_relation_without_database(self):
        adapter = self._get_adapter(self.base_profile_cfg)
        relation = DuckDBRelation.create(database=None, schema="main", identifier="tbl")

        self.assertFalse(adapter.catalog_capabilities(relation).native_partitioned_by)
        self.assertFalse(adapter.catalog_capabilities(None).native_partitioned_by)

    def test_credentials_capabilities_contents(self):
        profile_cfg = self._profile_with_attach(
            [
                {
                    "alias": "iceberg_cat",
                    "path": "warehouse",
                    "type": "iceberg",
                    "options": {"endpoint": "https://catalog.example.com"},
                    "capabilities": {"native_partitioned_by": True},
                },
                {
                    "path": "/path/to/other.duckdb",
                    "capabilities": {"native_partitioned_by": True},
                },
            ]
        )
        adapter = self._get_adapter(profile_cfg)

        capabilities = adapter.config.credentials._catalog_capabilities
        self.assertEqual(set(capabilities), {"iceberg_cat", "other"})
        self.assertTrue(capabilities["iceberg_cat"].native_partitioned_by)
        self.assertTrue(capabilities["other"].native_partitioned_by)
