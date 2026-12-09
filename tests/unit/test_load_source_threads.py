"""Regression test for #691: loading plugin sources from several threads.

With threads > 1, dbt loads sources concurrently, each on its own cursor of the
same environment. Two cursors creating the shared source schema at the same
moment made DuckDB reject one of them with "Catalog write-write conflict on
create".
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

    def _load_sources_concurrently(self, db_path):
        env = LocalEnvironment(DuckDBCredentials(path=str(db_path)))
        self.addCleanup(env.close)
        env._plugins["table"] = _TablePlugin("table", {})
        start = threading.Barrier(THREADS)

        def load(i):
            source = SourceConfig(
                name="src",
                identifier=f"t{i}",
                schema="raw",
                database=None,
                meta={},
                tags=[],
            )
            start.wait()
            env.load_source("table", source)

        with ThreadPoolExecutor(THREADS) as pool:
            for future in [pool.submit(load, i) for i in range(THREADS)]:
                future.result()
        return env

    def test_parallel_loads_into_a_new_schema(self):
        for round_ in range(ROUNDS):
            with self.subTest(round=round_):
                db_path = Path(self._tmp.name) / f"round{round_}.duckdb"
                env = self._load_sources_concurrently(db_path)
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


if __name__ == "__main__":
    unittest.main()
