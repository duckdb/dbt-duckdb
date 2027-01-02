"""Regression tests for loading plugin sources from several threads.

With threads > 1, dbt loads sources concurrently, each on its own cursor of the
same environment. Two cursors creating the shared source schema at the same
moment (#691), or replacing the same source because two models read it, made
DuckDB reject one of them with a "Catalog write-write conflict".
"""

import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pyarrow as pa

from dbt.adapters.duckdb.credentials import DuckDBCredentials
from dbt.adapters.duckdb.environments.local import LocalEnvironment
from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.utils import SourceConfig

THREADS = 8
# The race depends on timing; before the fix most rounds failed.
ROUNDS = 10


class _TablePlugin(BasePlugin):
    def load(self, source_config):
        return pa.table({"id": [1, 2, 3]})


class TestConcurrentLoadSource(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)

    def _load_sources_concurrently(self, db_path, identifiers, meta=None):
        env = LocalEnvironment(DuckDBCredentials(path=str(db_path)))
        self.addCleanup(env.close)
        env._plugins["table"] = _TablePlugin("table", {})
        start = threading.Barrier(THREADS)

        def load(identifier):
            source = SourceConfig(
                name="src",
                identifier=identifier,
                schema="raw",
                database=None,
                meta=meta or {},
                tags=[],
            )
            start.wait()
            env.load_source("table", source)

        with ThreadPoolExecutor(THREADS) as pool:
            for future in [pool.submit(load, identifier) for identifier in identifiers]:
                future.result()
        return env

    def test_parallel_loads_into_a_new_schema(self):
        for round_ in range(ROUNDS):
            with self.subTest(round=round_):
                db_path = Path(self._tmp.name) / f"round{round_}.duckdb"
                env = self._load_sources_concurrently(db_path, [f"t{i}" for i in range(THREADS)])
                handle = env.handle()
                try:
                    count = (
                        handle.cursor()
                        .execute(
                            "SELECT count(*) FROM information_schema.tables "
                            "WHERE table_schema = 'raw'"
                        )
                        .fetchall()[0][0]
                    )
                finally:
                    handle.close()
                self.assertEqual(count, THREADS)

    def test_parallel_loads_of_the_same_source(self):
        for materialization in ("table", "view"):
            with self.subTest(materialization=materialization):
                db_path = Path(self._tmp.name) / f"{materialization}.duckdb"
                env = self._load_sources_concurrently(
                    db_path, ["t"] * THREADS, {"materialization": materialization}
                )
                handle = env.handle()
                try:
                    rows = handle.cursor().execute("SELECT id FROM raw.t ORDER BY id").fetchall()
                finally:
                    handle.close()
                self.assertEqual(rows, [(1,), (2,), (3,)])


if __name__ == "__main__":
    unittest.main()
