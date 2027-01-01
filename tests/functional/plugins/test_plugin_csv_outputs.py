import os
import sqlite3
import tempfile

import pytest

from dbt.tests.util import relation_from_name
from dbt.tests.util import run_dbt

model_template = """
    {{{{ config(materialized='external', plugin='sql', format='csv'{options}) }}}}
    select 1 as id, 'a' as name union all select 2, 'b'
"""

csv_models = {
    "csv_default": "",
    "csv_delimiter": ", delimiter='|'",
    "csv_options_delimiter": ", options={'delimiter': ';'}",
    "csv_no_header": ", options={'header': false}",
    "csv_gzip": ", options={'compression': 'gzip'}",
}


class BasePluginSqliteOutputs:
    """Stores external models through the sqlalchemy plugin into a SQLite file."""

    @pytest.fixture(scope="class")
    def sqlite_path(self):
        fd, path = tempfile.mkstemp(prefix="satest_csv_", suffix=".db")
        os.close(fd)
        yield path
        os.unlink(path)

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, sqlite_path):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "plugins": [
                            {
                                "module": "sqlalchemy",
                                "alias": "sql",
                                "config": {"connection_url": f"sqlite:///{sqlite_path}"},
                            }
                        ],
                    }
                },
                "target": "dev",
            }
        }


class TestPluginCsvOutputs(BasePluginSqliteOutputs):
    """Plugins that store an external CSV model read it back with its write options."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{name}.sql": model_template.format(options=options)
            for name, options in csv_models.items()
        }

    def test_csv_outputs(self, project, sqlite_path):
        results = run_dbt()
        assert len(results) == len(csv_models)

        db = sqlite3.connect(sqlite_path)
        try:
            for name in csv_models:
                # the stored table matches the model's relation in DuckDB
                expected_columns = [
                    r[0]
                    for r in project.run_sql(
                        f"select column_name from information_schema.columns "
                        f"where table_name = '{name}' order by ordinal_position",
                        fetch="all",
                    )
                ]
                if name != "csv_no_header":
                    assert expected_columns == ["id", "name"], name
                columns = [r[1] for r in db.execute(f"PRAGMA table_info({name})")]
                assert columns == expected_columns, name
                rows = db.execute(f"SELECT * FROM {name} ORDER BY 1").fetchall()
                assert rows == [(1, "a"), (2, "b")], name
        finally:
            db.close()


class TestPluginCsvTextColumns(BasePluginSqliteOutputs):
    """Text columns of an external CSV model reach the plugin as text."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "csv_text.sql": """
                {{ config(materialized='external', plugin='sql', format='csv') }}
                select 1 as id, '00501' as zip
            """
        }

    def test_text_columns(self, project, sqlite_path):
        run_dbt()

        db = sqlite3.connect(sqlite_path)
        try:
            rows = db.execute("SELECT * FROM csv_text").fetchall()
        finally:
            db.close()
        assert rows == [(1, "00501")]


null_and_quote_models = {
    "csv_null": ", options={'null': '-'}",
    "csv_nullstr_literal": """, options={'nullstr': "'missing'"}""",
    "csv_null_escaped_literal": """, options={'null': "'it''s'"}""",
    "csv_quote": """, options={'quote': "'"}""",
    # the same character, spelled as a SQL string literal
    "csv_quote_literal": """, options={'quote': "''''"}""",
}


class TestPluginCsvNullAndQuote(BasePluginSqliteOutputs):
    """The stored table matches the model's view when the model sets null or quote."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{name}.sql": f"""
                {{{{ config(materialized='external', plugin='sql', format='csv'{options}) }}}}
                select 1 as id, 'a,b' as name union all select 2, null
            """
            for name, options in null_and_quote_models.items()
        }

    def test_null_and_quote(self, project, sqlite_path):
        run_dbt()

        expected = {name: [(1, "a,b"), (2, None)] for name in null_and_quote_models}
        viewed = {}
        for name in null_and_quote_models:
            relation = relation_from_name(project.adapter, name)
            rows = project.run_sql(f"select * from {relation} order by id", fetch="all")
            viewed[name] = [tuple(r) for r in rows]
        assert viewed == expected

        db = sqlite3.connect(sqlite_path)
        try:
            stored = {
                name: db.execute(f"SELECT * FROM {name} ORDER BY id").fetchall()
                for name in null_and_quote_models
            }
        finally:
            db.close()
        assert stored == expected


empty_models = {
    "csv_empty": """
        {{ config(materialized='external', plugin='sql', format='csv') }}
        select 1 as id, 'a' as name where false
    """,
    "csv_no_header_empty": """
        {{ config(materialized='external', plugin='sql', format='csv', options={'header': false}) }}
        select 1 as id, 'a' as name where false
    """,
    "parquet_per_thread_empty": """
        {{ config(materialized='external', plugin='sql', format='parquet',
                  options={'per_thread_output': true}) }}
        select 1 as id, 'a' as name where false
    """,
    # a model whose only row is NULL in every column writes the same file as an empty one
    "csv_all_null_row": """
        {{ config(materialized='external', plugin='sql', format='csv') }}
        select null::integer as id, null::varchar as name
    """,
}


class TestPluginEmptyExternalOutputs(BasePluginSqliteOutputs):
    """An external model that returns no rows reaches the plugin with its columns and
    no rows, without the row of NULLs its file holds."""

    @pytest.fixture(scope="class")
    def models(self):
        return {f"{name}.sql": sql for name, sql in empty_models.items()}

    def test_empty_outputs(self, project, sqlite_path):
        results = run_dbt()
        assert len(results) == len(empty_models)

        db = sqlite3.connect(sqlite_path)
        try:
            stored = {}
            for name in empty_models:
                columns = [r[1] for r in db.execute(f"PRAGMA table_info({name})")]
                assert columns == ["id", "name"], name
                stored[name] = db.execute(f"SELECT * FROM {name}").fetchall()
        finally:
            db.close()
        assert stored == {
            "csv_empty": [],
            "csv_no_header_empty": [],
            "parquet_per_thread_empty": [],
            "csv_all_null_row": [(None, None)],
        }


appended_sql = """
    {{ config(materialized='external', plugin='sql', format='parquet',
              options={'per_thread_output': true, 'append': true}) }}
    select * from (values (1, 'a'), (2, null)) t(id, name) where {{ var('rows', false) }}
"""


class TestPluginAppendedOutputRebuiltEmpty(BasePluginSqliteOutputs):
    """An empty rebuild of an appended output writes its sentinel file beside the older
    files: the plugin stores the older rows, as the model's view reads them."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"appended.sql": appended_sql}

    def test_empty_rebuild(self, project, sqlite_path):
        run_dbt(["run", "--vars", "rows: true"])
        # the model now returns no rows, so its sentinel row is written beside the older file
        run_dbt(["run"])

        relation = relation_from_name(project.adapter, "appended")
        view_rows = project.run_sql(f"select * from {relation} order by id", fetch="all")
        assert [tuple(r) for r in view_rows] == [(1, "a"), (2, None)]

        db = sqlite3.connect(sqlite_path)
        try:
            stored = db.execute("SELECT * FROM appended ORDER BY id").fetchall()
        finally:
            db.close()
        assert stored == [(1, "a"), (2, None)]


class TestPluginIntegersWithNulls(BasePluginSqliteOutputs):
    """Integer columns keep exact values when some rows are NULL (#1080)."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{fmt}_integers.sql": f"""
                {{{{ config(materialized='external', plugin='sql', format='{fmt}') }}}}
                select * from (values
                    (1, 9007199254740993, 5::integer), (2, null, null)
                ) t(id, big, small)
            """
            for fmt in ("csv", "parquet", "json")
        }

    def test_integers_with_nulls(self, project, sqlite_path):
        run_dbt()

        expected = [("1", "9007199254740993", "5"), ("2", None, None)]
        query = """
            select cast(id as varchar), cast(big as varchar), cast(small as varchar)
            from {} order by id
        """
        db = sqlite3.connect(sqlite_path)
        try:
            for fmt in ("csv", "parquet", "json"):
                stored = db.execute(query.format(f"{fmt}_integers")).fetchall()
                assert stored == expected, fmt
        finally:
            db.close()


class TestPluginPartitionedOutputs(BasePluginSqliteOutputs):
    """Partitioned Parquet and CSV models keep text partition keys exact (#1082)."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            f"{fmt}_partitioned_zips.sql": f"""
                {{{{ config(materialized='external', plugin='sql', format='{fmt}',
                          options={{'partition_by': 'zip'}}) }}}}
                select * from (values (1, '00501'), (2, '10001')) t(id, zip)
            """
            for fmt in ("parquet", "csv")
        }

    def test_partitioned_text_column(self, project, sqlite_path):
        run_dbt()

        db = sqlite3.connect(sqlite_path)
        try:
            for fmt in ("parquet", "csv"):
                rows = db.execute(
                    f"SELECT id, zip FROM {fmt}_partitioned_zips ORDER BY id"
                ).fetchall()
                assert rows == [(1, "00501"), (2, "10001")], fmt
        finally:
            db.close()
