import pytest
from dbt.tests.util import run_dbt

from dbt.adapters.duckdb.connections import DuckDBConnectionManager

macros__drop_relation_by_name = """
{% macro drop_relation_by_name(database, schema, identifier, type) %}
  {%- set relation = api.Relation.create(
      database=database, schema=schema, identifier=identifier, type=type) -%}
  {% do adapter.drop_relation(relation) %}
{% endmacro %}
"""

models__cap_table = """
{{ config(materialized='table') }}

select 1 as id, 'a' as value
"""

models__cap_incremental = """
{{ config(materialized='incremental', unique_key='id') }}

{% if is_incremental() %}
select 1 as id, 'b' as value
union all
select 2 as id, 'c' as value
{% else %}
select 1 as id, 'a' as value
{% endif %}
"""


def _drop_relation(project, identifier, type="table", expect_pass=True):
    database = project.adapter.config.credentials.database
    return run_dbt(
        [
            "run-operation",
            "drop_relation_by_name",
            "--args",
            f"{{database: {database}, schema: {project.test_schema}, identifier: {identifier}, type: {type}}}",
        ],
        expect_pass=expect_pass,
    )


def _relation_count(project, catalog_view, name_column, identifier):
    database = project.adapter.config.credentials.database
    rows = project.run_sql(
        f"""
        select count(*) from {catalog_view}
        where database_name = '{database}'
          and schema_name = '{project.test_schema}'
          and {name_column} = '{identifier}'
        """,
        fetch="one",
    )
    return rows[0]


def _table_count(project, identifier):
    return _relation_count(project, "duckdb_tables()", "table_name", identifier)


def _drop_sql(project, identifier):
    """The DROP statement dbt executed for the relation, from DuckDB's query log."""
    rows = project.run_sql(
        f"""
        select message from duckdb_logs()
        where message ilike '%drop table%'
          and message ilike '%{project.test_schema}%'
          and message ilike '%{identifier}%'
        order by timestamp
        """,
        fetch="all",
    )
    assert rows, f"No DROP statement for {identifier} in DuckDB query log"
    return rows[-1][0].lower()


def _create_table(project):
    project.run_sql("call enable_logging()")
    project.run_sql(f"create schema if not exists {project.test_schema}")
    project.run_sql(f"create table {project.test_schema}.cap_t (id integer)")


def _log_watermark(project):
    """Latest DuckDB query-log timestamp; later statements log after it."""
    project.run_sql("call enable_logging()")
    rows = project.run_sql(
        "select coalesce(max(timestamp), timestamp 'epoch') from duckdb_logs()",
        fetch="one",
    )
    return rows[0]


def _log_messages_after(project, watermark):
    rows = project.run_sql(
        f"""
        select message from duckdb_logs()
        where timestamp > timestamp '{watermark}'
        order by timestamp
        """,
        fetch="all",
    )
    return [row[0] for row in rows]


def _is_begin(message):
    text = message.strip()
    if text.startswith("/*"):
        text = text.split("*/", 1)[-1].strip()
    return text.lower().startswith("begin")


class BaseCatalogCapabilities:
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "catalog_capabilities",
            "macro-paths": ["macros"],
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {"drop_relation_by_name.sql": macros__drop_relation_by_name}


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake catalogs do not drop with cascade by default"
)
class TestDropRelationCascadeDefault(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        # Avoid mutating the session-scoped fixture in-place.
        target = dict(dbt_profile_target)
        target.pop("is_ducklake", None)
        return target

    def test_drop_uses_cascade(self, project):
        _create_table(project)

        _drop_relation(project, "cap_t")

        assert "cascade" in _drop_sql(project, "cap_t")
        assert _table_count(project, "cap_t") == 0


class TestDropRelationCascadeDisabled(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {"supports_drop_cascade": False}
        return target

    def test_drop_omits_cascade(self, project):
        _create_table(project)

        _drop_relation(project, "cap_t")

        assert "cascade" not in _drop_sql(project, "cap_t")
        assert _table_count(project, "cap_t") == 0


class TestRebuildDefaults(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "cap_table.sql": models__cap_table,
            "cap_incremental.sql": models__cap_incremental,
        }

    def test_table_and_incremental_rebuilds(self, project):
        run_dbt(["run"])
        run_dbt(["run"])
        run_dbt(["run", "--full-refresh", "--select", "cap_incremental"])

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]


class TestRebuildWithoutRenameOrTransactions(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_transactions": False,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "cap_table.sql": models__cap_table,
            "cap_incremental.sql": models__cap_incremental,
        }

    def test_table_and_incremental_rebuild_in_place(self, project, monkeypatch):
        run_dbt(["run"])

        # Capture the SQL statements dbt itself sends rather than reading
        # duckdb_logs(): extensions such as MotherDuck log internal
        # `BEGIN TRANSACTION` statements on their own connections.
        messages = []
        original_add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            try:
                return original_add_query(self, sql, *args, **kwargs)
            finally:
                messages.append(sql)

        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)

        # Second run rebuilds both relations in place under their final names.
        # Single-threaded so the query log orders each rebuild's statements.
        run_dbt(["run", "--threads", "1"])
        run_dbt(["run", "--full-refresh", "--select", "cap_incremental", "--threads", "1"])

        # supports_transactions is false, so no BEGIN may wrap a rebuild:
        # between each relation's rebuild drop and its CREATE there is no
        # BEGIN. Setup statements outside that window may still BEGIN.
        normalized = [" ".join(message.lower().split()) for message in messages]
        for relation in ("cap_table", "cap_incremental"):
            drop_at = next(
                (
                    i
                    for i, message in enumerate(normalized)
                    if "drop table if exists" in message and f'"{relation}"' in message
                ),
                None,
            )
            assert drop_at is not None, f"No rebuild drop for {relation} in log slice"
            create_at = next(
                (
                    i
                    for i, message in enumerate(normalized)
                    if i > drop_at and "create table" in message and f'"{relation}"' in message
                ),
                None,
            )
            assert create_at is not None, f"No rebuild CREATE for {relation} in log slice"
            begins = [message for message in messages[drop_at:create_at] if _is_begin(message)]
            assert not begins, f"BEGIN during {relation} rebuild: {begins}"

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_table order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]
        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]


models__replace_table = """
{{ config(materialized='table') }}

{% if var('fail', false) %}
select error('build failed')::integer as id
{% elif var('extend_self', false) %}
select id from {{ this }} union all select 2 as id
{% else %}
select 1 as id
{% endif %}
"""

models__replace_contract = """
{{ config(materialized='table') }}

select 1 as id
"""

models__replace_contract_yml = """
version: 2
models:
  - name: replace_contract
    config:
      contract:
        enforced: true
    columns:
      - name: id
        data_type: integer
"""

models__replace_view_or_table = """
{{ config(materialized=var('kind', 'view')) }}

select 1 as id
"""


class TestRebuildWithCreateOrReplace(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_transactions": False,
            "supports_create_or_replace": True,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "replace_table.sql": models__replace_table,
            "replace_contract.sql": models__replace_contract,
            "replace_contract.yml": models__replace_contract_yml,
            "replace_view_or_table.sql": models__replace_view_or_table,
            "cap_incremental.sql": models__cap_incremental,
        }

    @pytest.fixture
    def statements(self, project, monkeypatch):
        messages = []
        original_add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            messages.append(" ".join(sql.lower().split()))
            return original_add_query(self, sql, *args, **kwargs)

        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)

        def for_relation(identifier):
            found = [m for m in messages if f'"{identifier}"' in m]
            messages.clear()
            return found

        return for_relation

    @staticmethod
    def _ids(project, identifier):
        rows = project.run_sql(
            f"select id from {project.test_schema}.{identifier} order by id", fetch="all"
        )
        return [row[0] for row in rows]

    @staticmethod
    def _replaced(messages):
        replaced = any("create or replace table" in m for m in messages)
        dropped = any("drop table" in m or "drop view" in m for m in messages)
        assert replaced != dropped, messages
        return replaced

    def test_table_is_replaced_without_a_drop(self, project, statements):
        run_dbt(["run", "--select", "replace_table"])
        assert not any("or replace" in m for m in statements("replace_table"))

        run_dbt(["run", "--select", "replace_table"])
        assert self._replaced(statements("replace_table"))
        assert self._ids(project, "replace_table") == [1]

        run_dbt(["run", "--select", "replace_table", "--vars", "extend_self: true"])
        assert self._ids(project, "replace_table") == [1, 2]

        run_dbt(["run", "--select", "replace_table", "--vars", "fail: true"], expect_pass=False)
        assert self._ids(project, "replace_table") == [1, 2]

    def test_incremental_full_refresh_is_replaced(self, project, statements):
        run_dbt(["run", "--select", "cap_incremental"])
        run_dbt(["run", "--select", "cap_incremental"])
        assert self._ids(project, "cap_incremental") == [1, 2]
        statements("cap_incremental")

        run_dbt(["run", "--select", "cap_incremental", "--full-refresh"])
        assert self._replaced(statements("cap_incremental"))
        assert self._ids(project, "cap_incremental") == [1]

    def test_contract_is_dropped_and_recreated(self, project, statements):
        run_dbt(["run", "--select", "replace_contract"])
        statements("replace_contract")
        run_dbt(["run", "--select", "replace_contract"])
        assert not self._replaced(statements("replace_contract"))
        assert self._ids(project, "replace_contract") == [1]

    def test_view_is_dropped_before_the_table_is_created(self, project, statements):
        run_dbt(["run", "--select", "replace_view_or_table"])
        statements("replace_view_or_table")
        run_dbt(["run", "--select", "replace_view_or_table", "--vars", "kind: table"])
        assert not self._replaced(statements("replace_view_or_table"))
        assert self._ids(project, "replace_view_or_table") == [1]


models__cap_python_incremental = """
def model(dbt, session):
    dbt.config(materialized="incremental", unique_key="id")
    return session.sql("select 1 as id, 'a' as value")
"""


class TestPythonIncrementalRenameSwap(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_transactions": False,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {"cap_python_incremental.py": models__cap_python_incremental}

    def test_python_full_refresh_renames_into_place(self, project):
        run_dbt(["run"])
        watermark = _log_watermark(project)
        run_dbt(["run", "--full-refresh"])

        # Python models keep the build-and-rename swap even without rename
        # support: the intermediate relation is renamed onto the target.
        messages = [message.lower() for message in _log_messages_after(project, watermark)]
        assert any(
            "rename" in message and "cap_python_incremental" in message for message in messages
        )

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_python_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]


models__cap_view = """
{{ config(materialized='view') }}
select 1 as id, 'a' as value
"""


class TestViewRebuildWithoutRenameOrTransactions(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_drop_cascade": False,
            "supports_transactions": False,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {"cap_view.sql": models__cap_view}

    def test_view_rebuilds_in_place_without_rename_cascade_or_begin(self, project, monkeypatch):
        run_dbt(["run"])

        messages = []
        original_add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            try:
                return original_add_query(self, sql, *args, **kwargs)
            finally:
                messages.append(sql)

        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)

        run_dbt(["run", "--threads", "1"])

        normalized = [" ".join(message.lower().split()) for message in messages]
        assert not any("rename" in message and "cap_view" in message for message in normalized)

        drop_at = next(
            (
                i
                for i, message in enumerate(normalized)
                if "drop view if exists" in message and '"cap_view"' in message
            ),
            None,
        )
        assert drop_at is not None, f"No rebuild DROP VIEW in log: {normalized}"
        assert "cascade" not in normalized[drop_at]

        create_at = next(
            (
                i
                for i, message in enumerate(normalized)
                if i > drop_at and "create view" in message and '"cap_view"' in message
            ),
            None,
        )
        assert create_at is not None, f"No rebuild CREATE VIEW in log: {normalized}"
        begins = [message for message in messages[drop_at:create_at] if _is_begin(message)]
        assert not begins, f"BEGIN during cap_view rebuild: {begins}"

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_view order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]


macros__remote_staging_options = """
{% macro duckdb__create_table_options(relation, temporary) %}
  {{ return("/* options-for-" ~ relation.identifier ~ " */") }}
{% endmacro %}
"""


class TestRemoteStagingReceivesCreateTableOptions(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "uses_remote_temp_schema": True,
        }
        return target

    @pytest.fixture(scope="class")
    def macros(self):
        return {"remote_staging_options.sql": macros__remote_staging_options}

    @pytest.fixture(scope="class")
    def models(self):
        return {"cap_incremental.sql": models__cap_incremental}

    def test_remote_staging_table_invokes_create_table_options(self, project, monkeypatch):
        run_dbt(["run"])

        messages = []
        original_add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            try:
                return original_add_query(self, sql, *args, **kwargs)
            finally:
                messages.append(sql)

        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)

        run_dbt(["run"])

        normalized = [" ".join(message.lower().split()) for message in messages]
        assert any(
            "create table" in message
            and "dbt_temp" in message
            and "/* options-for-cap_incremental__" in message
            for message in normalized
        ), f"Expected create_table_options comment on remote staging table: {normalized}"


models__cap_incremental_with_properties = """
{{ config(
    materialized='incremental',
    unique_key='id',
    table_properties="/* static-target-props */"
) }}
select 1 as id, 'a' as value
"""


class TestRemoteStagingSkipsStaticTableProperties(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "uses_remote_temp_schema": True,
        }
        return target

    @pytest.fixture(scope="class")
    def models(self):
        return {"cap_incremental_props.sql": models__cap_incremental_with_properties}

    def test_remote_staging_table_does_not_inherit_static_table_properties(
        self, project, monkeypatch
    ):
        messages = []
        original_add_query = DuckDBConnectionManager.add_query

        def record_query(self, sql, *args, **kwargs):
            try:
                return original_add_query(self, sql, *args, **kwargs)
            finally:
                messages.append(sql)

        monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)

        run_dbt(["run"])
        run_dbt(["run"])

        normalized = [" ".join(message.lower().split()) for message in messages]
        assert any(
            "create table" in message
            and '"cap_incremental_props"' in message
            and "/* static-target-props */" in message
            for message in normalized
        ), f"Expected static table_properties on target table: {normalized}"

        staging_creates = [
            message
            for message in normalized
            if "create table" in message and "dbt_temp" in message
        ]
        assert staging_creates, f"Expected remote staging CREATE TABLE: {normalized}"
        assert all("/* static-target-props */" not in message for message in staging_creates), (
            f"Static table_properties leaked onto remote staging table: {staging_creates}"
        )


seeds__cap_seed = """id,value
1,a
2,b
"""

seeds__cap_seed_slow = """id,value
1,a
2,b
"""

snapshots__cap_snapshot = """
{% snapshot cap_snapshot %}
{{
    config(
      target_schema=schema,
      unique_key='id',
      strategy='check',
      check_cols=['value'],
    )
}}
select 1 as id, 'a' as value
{% endsnapshot %}
"""

macros__schema_ddl_ops = """
{% macro create_and_drop_schema(database, schema) %}
  {%- set relation = api.Relation.create(database=database, schema=schema) -%}
  {% do adapter.create_schema(relation) %}
  {% do adapter.drop_schema(relation) %}
{% endmacro %}
"""


def _record_queries(monkeypatch):
    messages = []
    original_add_query = DuckDBConnectionManager.add_query

    def record_query(self, sql, *args, **kwargs):
        try:
            return original_add_query(self, sql, *args, **kwargs)
        finally:
            messages.append(sql)

    monkeypatch.setattr(DuckDBConnectionManager, "add_query", record_query)
    return messages


def _statements_inside_transaction(messages):
    """Return SQL statements executed while an explicit BEGIN transaction is open.

    dbt-core itself opens and immediately commits empty transactions around
    command-level hook phases (on-run-start / on-run-end / run-operation); those
    empty BEGIN/COMMIT pairs do not execute any catalog statements.
    """
    in_tx = False
    inside = []
    for msg in messages:
        if _is_begin(msg):
            in_tx = True
        elif msg.strip().lower() in ("commit", "rollback"):
            in_tx = False
        elif in_tx:
            inside.append(msg)
    return inside


class TestNoTransactionsAcrossOperations(BaseCatalogCapabilities):
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target):
        target = dict(dbt_profile_target)
        target["capabilities"] = {
            "supports_rename": False,
            "supports_drop_cascade": False,
            "supports_transactions": False,
            "uses_remote_temp_schema": True,
        }
        return target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "name": "catalog_capabilities",
            "macro-paths": ["macros"],
            "seeds": {
                "catalog_capabilities": {
                    "cap_seed_slow": {"+fast": False},
                }
            },
        }

    @pytest.fixture(scope="class")
    def macros(self):
        return {
            "drop_relation_by_name.sql": macros__drop_relation_by_name,
            "schema_ddl_ops.sql": macros__schema_ddl_ops,
        }

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "cap_table.sql": models__cap_table,
            "cap_view.sql": models__cap_view,
            "cap_incremental.sql": models__cap_incremental,
            "cap_python_incremental.py": models__cap_python_incremental,
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "cap_seed.csv": seeds__cap_seed,
            "cap_seed_slow.csv": seeds__cap_seed_slow,
        }

    @pytest.fixture(scope="class")
    def snapshots(self):
        return {
            "cap_snapshot.sql": snapshots__cap_snapshot,
        }

    def test_no_begin_for_schema_ddl(self, project, monkeypatch):
        messages = _record_queries(monkeypatch)
        database = project.adapter.config.credentials.database
        extra_schema = f"{project.test_schema}_ddl"
        run_dbt(
            [
                "run-operation",
                "create_and_drop_schema",
                "--args",
                f"{{database: {database}, schema: {extra_schema}}}",
            ]
        )
        inside = _statements_inside_transaction(messages)
        assert not inside, f"Unexpected statements inside transaction during schema DDL: {inside}"

    def test_no_begin_for_seeds(self, project, monkeypatch):
        messages = _record_queries(monkeypatch)
        # Initial seed (create_schema + create_csv_table + load_csv_rows fast & slow)
        run_dbt(["seed", "--threads", "1"])
        # Re-seed without full-refresh (truncate_relation + load_csv_rows)
        run_dbt(["seed", "--threads", "1"])
        # Full-refresh seed (drop_relation + create_csv_table + load_csv_rows)
        run_dbt(["seed", "--full-refresh", "--threads", "1"])

        inside = _statements_inside_transaction(messages)
        assert not inside, f"Unexpected statements inside transaction during dbt seed: {inside}"

    def test_no_begin_for_table_view_and_incremental(self, project, monkeypatch):
        messages = _record_queries(monkeypatch)
        # Initial run (schema creation, table, view, SQL & Python incremental)
        run_dbt(["run", "--threads", "1"])
        # Incremental run (get_columns_in_relation, remote temp schema dispatch, staging table, DML)
        run_dbt(["run", "--threads", "1"])
        # Full-refresh incremental
        run_dbt(["run", "--full-refresh", "--select", "cap_incremental", "--threads", "1"])

        inside = _statements_inside_transaction(messages)
        assert not inside, f"Unexpected statements inside transaction during dbt run: {inside}"

        rows = project.run_sql(
            f"select id, value from {project.test_schema}.cap_incremental order by id",
            fetch="all",
        )
        assert [tuple(row) for row in rows] == [(1, "a")]

    def test_no_begin_for_snapshot_staging(self, project, monkeypatch):
        # First snapshot creates the target table
        run_dbt(["snapshot", "--threads", "1"])

        messages = _record_queries(monkeypatch)
        # Second snapshot builds the remote staging table before merging
        run_dbt(["snapshot", "--threads", "1"])

        normalized = [" ".join(m.lower().split()) for m in messages]
        staging_at = next(
            (
                i
                for i, m in enumerate(normalized)
                if "create table" in m and "dbt_temp" in m and "cap_snapshot" in m
            ),
            None,
        )
        assert staging_at is not None, f"No snapshot staging CREATE TABLE in log: {normalized}"
        # No statements inside a transaction through staging table creation (including remote
        # temp schema creation and metadata queries). dbt-core's default snapshot materialization
        # still calls statement('main') for the final merge.
        inside = _statements_inside_transaction(messages[: staging_at + 1])
        assert not inside, (
            f"Unexpected statements inside transaction during snapshot staging: {inside}"
        )
