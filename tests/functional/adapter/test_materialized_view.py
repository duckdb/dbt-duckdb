"""Functional tests for the trigger-maintained materialized_view materialization."""

import os
import shutil
import tempfile

import duckdb
import pytest
from packaging.version import Version

from dbt.tests.adapter.catalog.relation_types import CatalogRelationTypes
from dbt.tests.adapter.materialized_view.basic import MaterializedViewBasic
from dbt.tests.adapter.materialized_view.changes import MaterializedViewChanges
from dbt.tests.adapter.materialized_view.changes import MaterializedViewChangesApplyMixin
from dbt.tests.adapter.materialized_view.changes import MaterializedViewChangesContinueMixin
from dbt.tests.adapter.materialized_view.changes import MaterializedViewChangesFailMixin
from dbt.tests.util import get_connection
from dbt.tests.util import get_model_file
from dbt.tests.util import run_dbt
from dbt.tests.util import run_dbt_and_capture
from dbt.tests.util import set_model_file
from dbt.tests.util import write_file

HAS_TRIGGERS = Version(duckdb.__version__) >= Version("2.0.0.dev0")
requires_triggers = pytest.mark.skipif(
    not HAS_TRIGGERS, reason="materialized_view needs DuckDB >= 2.0 (CREATE TRIGGER)"
)
# DuckDB 2.0.x breaks writes to a table with two MERGE triggers for one event. dbt doesn't
# detect the version, so delete+insert is the default and a second merge view on an
# upstream is always refused.
DEFAULT_STRATEGY = "delete+insert"
STRATEGIES = ("merge", "delete+insert")


def trigger_ops(strategy):
    return ["merge"] if strategy == "merge" else ["1_delete", "2_insert"]


def triggers_per_upstream(strategy=DEFAULT_STRATEGY):
    return 3 * len(trigger_ops(strategy))


def expected_trigger_names(schema, mv_name, strategy=DEFAULT_STRATEGY):
    return sorted(
        f"dbt_mv:{schema}:{mv_name}:{event}:{op}"
        for event in ("insert", "update", "delete")
        for op in trigger_ops(strategy)
    )


pytestmark = [
    pytest.mark.skip_profile(
        "md", reason="MotherDuck does not support trigger-maintained materialized views"
    ),
    pytest.mark.skip_database_type(
        "ducklake", reason="Triggers on DuckLake tables aren't covered yet"
    ),
]


sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: orders
      - name: regions
"""

customers_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

customers_renamed_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (2, 'north'), (3, 'east')) as t(customer_id, region_code)
"""

customers_new_column_sql = """
{{ config(materialized='table') }}
select 1 as extra, * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

customers_retyped_sql = """
{{ config(materialized='table') }}
select customer_id::bigint as customer_id, region_code
from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""

order_totals_full_sql = """
{{ config(materialized='materialized_view') }}
select c.region_code, sum(o.amount) as total, count(*) as n
from {{ source('raw', 'orders') }} o
join {{ ref('customers') }} c using (customer_id)
group by all
"""

order_totals_keyed_sql = """
{{ config(materialized='materialized_view', refresh='keyed', refresh_key='customer_id') }}
select o.customer_id, any_value(r.region_name) as region_name, sum(o.amount) as total, count(*) as n
from {{ source('raw', 'orders') }} o
join {{ ref('customers') }} c using (customer_id)
join {{ source('raw', 'regions') }} r using (region_code)
group by all
"""

ORDER_TOTALS_FULL_QUERY = """
select c.region_code, sum(o.amount) as total, count(*) as n
from {schema}.orders o join {schema}.customers c using (customer_id)
group by all
"""

ORDER_TOTALS_KEYED_QUERY = """
select o.customer_id, any_value(r.region_name) as region_name, sum(o.amount) as total, count(*) as n
from {schema}.orders o
join {schema}.customers c using (customer_id)
join {schema}.regions r using (region_code)
group by all
"""


def create_sources(project):
    s = project.test_schema
    project.run_sql(f"create table {s}.orders (order_id int, customer_id int, amount int)")
    project.run_sql(f"insert into {s}.orders values (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 7)")
    project.run_sql(f"create table {s}.regions (region_code varchar, region_name varchar)")
    project.run_sql(
        f"insert into {s}.regions values ('north', 'North'), ('south', 'South'), ('east', 'East')"
    )


def rows(project, sql):
    return sorted(project.run_sql(sql, fetch="all"), key=repr)


def assert_mv_current(project, mv_name, query):
    s = project.test_schema
    actual = rows(project, f"select * from {s}.{mv_name}")
    expected = rows(project, query.format(schema=s))
    assert actual == expected


def mv_triggers(project, mv_name, schema=None):
    """(table_name, trigger_name) of the triggers that maintain one view, on any table, with
    the version field (the last part of the name) left off."""
    schema = schema or project.test_schema
    return [
        (table, strip_version(name))
        for table, name in rows(
            project,
            f"""
            select table_name, trigger_name from duckdb_triggers()
            where starts_with(trigger_name, 'dbt_mv:{schema}:{mv_name}:')
            """,
        )
    ]


def strip_version(trigger_name):
    return ":".join(trigger_name.split(":")[:5])


def mv_versions(project, mv_name):
    """The version fields of a view's triggers: '<definition hash>-<settings hash>'."""
    return {
        name.split(":")[5]
        for (name,) in rows(
            project,
            f"select trigger_name from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{project.test_schema}:{mv_name}:')",
        )
    }


def mv_config(sql, **config):
    """Replace a model's config() call."""
    args = ", ".join(
        f"{k}={v!r}" for k, v in {"materialized": "materialized_view", **config}.items()
    )
    head, _, rest = sql.partition("}}")
    return "\n{{ config(" + args + ") }}" + rest


def exercise_dml(project, mv_name, query):
    """Insert, update, delete and truncate the source and check the MV after each write."""
    s = project.test_schema
    assert_mv_current(project, mv_name, query)

    project.run_sql(f"insert into {s}.orders values (5, 2, 100), (6, 3, 1)")
    assert_mv_current(project, mv_name, query)

    project.run_sql(f"update {s}.orders set amount = amount * 2 where customer_id = 1")
    assert_mv_current(project, mv_name, query)

    project.run_sql(f"update {s}.orders set customer_id = 2 where order_id = 4")
    assert_mv_current(project, mv_name, query)

    project.run_sql(f"delete from {s}.orders where customer_id = 2")
    assert_mv_current(project, mv_name, query)

    project.run_sql(f"truncate {s}.orders")
    assert_mv_current(project, mv_name, query)
    assert rows(project, f"select * from {s}.{mv_name}") == []

    project.run_sql(f"insert into {s}.orders values (7, 1, 3), (8, 2, 4)")
    assert_mv_current(project, mv_name, query)


class BaseMaterializedView:
    mv_sql = order_totals_full_sql

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": cls.mv_sql,
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project):
        create_sources(project)
        run_dbt(["run"])


@requires_triggers
class TestMaterializedViewFullRefresh(BaseMaterializedView):
    def test_dml_keeps_mv_current(self, project):
        s = project.test_schema
        triggers = mv_triggers(project, "order_totals")
        assert {t for t, _ in triggers} == {"orders", "customers"}
        assert sorted({n for _, n in triggers}) == expected_trigger_names(s, "order_totals")
        assert len(triggers) == 2 * triggers_per_upstream()

        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        project.run_sql(f"update {s}.customers set region_code = 'west' where customer_id = 1")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        with pytest.raises(Exception):
            project.run_sql(f"insert into {s}.orders values (9, 1, 'not a number')")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewRebuild(BaseMaterializedView):
    def test_rebuild_mv(self, project):
        before = mv_triggers(project, "order_totals")
        assert len(before) == 2 * triggers_per_upstream()

        run_dbt(["run", "-s", "order_totals"])
        assert mv_triggers(project, "order_totals") == before
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        write_file(
            order_totals_full_sql.replace("materialized_view", "table"),
            project.project_root,
            "models",
            "order_totals.sql",
        )
        run_dbt(["run", "-s", "order_totals"])
        assert mv_triggers(project, "order_totals") == []


@requires_triggers
class TestMaterializedViewUpstreamTableRebuild(BaseMaterializedView):
    def test_rebuild_upstream_table(self, project):
        s = project.test_schema
        # Same columns: dbt reloads customers in place and the triggers refresh the view
        write_file(customers_renamed_sql, project.project_root, "models", "customers.sql")
        run_dbt(["run", "-s", "customers"])
        assert rows(project, f"select region_code from {s}.customers where customer_id = 2") == [
            ("north",)
        ]
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A new column, in another position: dbt adds it and still reloads in place
        write_file(customers_new_column_sql, project.project_root, "models", "customers.sql")
        run_dbt(["run", "-s", "customers"])
        assert rows(project, f"select extra from {s}.customers limit 1") == [(1,)]
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A retyped column: dbt swaps the table, detaches the view and warns
        write_file(customers_retyped_sql, project.project_root, "models", "customers.sql")
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "can no longer be refreshed by trigger" in log
        assert "column(s) customer_id, extra of" in log
        assert "order_totals" in log
        assert mv_triggers(project, "order_totals") == []

        run_dbt(["run", "-s", "order_totals"])
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewKeyed(BaseMaterializedView):
    mv_sql = order_totals_keyed_sql

    def test_keyed_refresh(self, project):
        s = project.test_schema
        triggers = rows(
            project,
            f"""
            select table_name, event_manipulation, sql from duckdb_triggers()
            where starts_with(trigger_name, 'dbt_mv:{s}:order_totals:')
            """,
        )
        assert len(triggers) == 3 * triggers_per_upstream()
        for table, event, sql in triggers:
            if table in ("orders", "customers"):
                # These upstreams carry customer_id: recompute just the touched keys
                assert "__dbt_keys" in sql, (table, event)
            else:
                # regions has no customer_id, so its writes refresh the whole view
                assert table == "regions"
                assert "__dbt_keys" not in sql

        exercise_dml(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)

        # Changing a dimension (full-refresh triggers) and a keyed upstream both propagate
        project.run_sql(
            f"update {s}.regions set region_name = 'Norte' where region_code = 'north'"
        )
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
        project.run_sql(f"update {s}.customers set region_code = 'south' where customer_id = 1")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
        project.run_sql(f"delete from {s}.customers where customer_id = 2")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)

        run_dbt(["run", "-s", "order_totals"])
        exercise_dml(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)


@requires_triggers
class TestMaterializedViewKeyNotUnique(BaseMaterializedView):
    mv_sql = order_totals_full_sql.replace(
        "materialized='materialized_view'",
        "materialized='materialized_view', refresh='keyed', refresh_key='n'",
    )

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project):
        create_sources(project)
        results = run_dbt(["run"], expect_pass=False)
        cls.results = results

    def test_non_unique_key_errors(self, project):
        failed = [r for r in self.results if r.status == "error"]
        assert len(failed) == 1
        assert "is not unique" in failed[0].message


@requires_triggers
class TestMaterializedViewIncrementalMergeUpstream:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "events.sql": """
{{ config(materialized='incremental', unique_key='id', incremental_strategy=var('strategy', 'merge')) }}
select * from (values (1, 10), (2, 20)) as t(id, v)
{% if is_incremental() %} where id > 100 {% endif %}
""",
            "event_totals.sql": """
{{ config(materialized='materialized_view') }}
select sum(v) as total from {{ ref('events') }}
""",
        }

    def test_merge_strategy_errors_clearly(self, project):
        run_dbt(["run"])
        results = run_dbt(["run", "-s", "events"], expect_pass=False)
        assert "MERGE INTO a table with triggers" in results[0].message
        assert "event_totals" in results[0].message

        # delete+insert works, and the full-refresh path reloads in place
        run_dbt(["run", "-s", "events", "--vars", "strategy: delete+insert"])
        run_dbt(["run", "-s", "events", "--full-refresh", "--vars", "strategy: delete+insert"])
        s = project.test_schema
        project.run_sql(f"insert into {s}.events values (3, 5)")
        assert rows(project, f"select total from {s}.event_totals") == [(35,)]


view_upstream_models = {
    "base_view.sql": "{{ config(materialized='view') }} select 1 as id",
    "mv_on_view.sql": "{{ config(materialized='materialized_view') }} select * from {{ ref('base_view') }}",
}


@requires_triggers
class TestMaterializedViewViewUpstreamErrors:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return view_upstream_models

    def test_view_upstream_errors(self, project):
        results = run_dbt(["run"], expect_pass=False)
        failed = [r for r in results if r.status == "error"]
        assert len(failed) == 1
        assert "which is a view" in failed[0].message
        assert "triggers only fire on tables" in failed[0].message


@requires_triggers
class TestMaterializedViewChainErrors:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "base.sql": "{{ config(materialized='table') }} select 1 as id",
            "mv1.sql": "{{ config(materialized='materialized_view') }} select * from {{ ref('base') }}",
            "mv2.sql": "{{ config(materialized='materialized_view') }} select * from {{ ref('mv1') }}",
        }

    def test_chain_errors(self, project):
        results = run_dbt(["run"], expect_pass=False)
        failed = [r for r in results if r.status == "error"]
        assert len(failed) == 1
        assert "Chaining isn't supported" in failed[0].message


@requires_triggers
class TestMaterializedViewCrossDatabaseErrors:
    @pytest.fixture(scope="class")
    @classmethod
    def other_db(cls):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = os.path.join(temp_dir, "mv_other.duckdb")
            db = duckdb.connect(path)
            db.execute("create table main.things as select 1 as id")
            db.close()
            yield path

    @pytest.fixture(scope="class")
    @classmethod
    def profiles_config_update(cls, dbt_profile_target, other_db):
        return {
            "test": {
                "outputs": {
                    "dev": {
                        "type": "duckdb",
                        "path": dbt_profile_target.get("path", ":memory:"),
                        "attach": [{"path": other_db, "alias": "mv_other"}],
                    }
                },
                "target": "dev",
            }
        }

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": """
version: 2
sources:
  - name: other
    database: mv_other
    schema: main
    tables:
      - name: things
""",
            "mv_cross_db.sql": "{{ config(materialized='materialized_view') }} select * from {{ source('other', 'things') }}",
        }

    def test_cross_database_upstream_errors(self, project):
        results = run_dbt(["run"], expect_pass=False)
        assert "can't reach across databases" in results[0].message
        assert "mv_other" in results[0].message


@requires_triggers
class TestMaterializedViewSeedUpstream:
    @pytest.fixture(scope="class")
    @classmethod
    def seeds(cls):
        return {"prices.csv": "item,price\na,1\nb,2\n"}

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "price_total.sql": "{{ config(materialized='materialized_view') }} select sum(price) as total from {{ ref('prices') }}",
        }

    def test_reseeding_refreshes_mv(self, project):
        run_dbt(["seed"])
        run_dbt(["run"])
        s = project.test_schema
        assert rows(project, f"select total from {s}.price_total") == [(3,)]

        write_file("item,price\na,1\nb,2\nc,10\n", project.project_root, "seeds", "prices.csv")
        run_dbt(["seed"])
        assert rows(project, f"select total from {s}.price_total") == [(13,)]

        # --full-refresh reloads the table in place instead of dropping it
        write_file("item,price\na,5\n", project.project_root, "seeds", "prices.csv")
        run_dbt(["seed", "--full-refresh"])
        assert len(mv_triggers(project, "price_total")) == triggers_per_upstream()
        assert rows(project, f"select total from {s}.price_total") == [(5,)]

        # ...also when the seed gains a column
        write_file("item,qty,price\na,1,5\nb,2,6\n", project.project_root, "seeds", "prices.csv")
        run_dbt(["seed", "--full-refresh"])
        assert len(mv_triggers(project, "price_total")) == triggers_per_upstream()
        assert rows(project, f"select total from {s}.price_total") == [(11,)]

        # A retyped column detaches the view with a warning instead of silently
        write_file("item,qty,price\na,1,5.5\n", project.project_root, "seeds", "prices.csv")
        _, log = run_dbt_and_capture(["seed", "--full-refresh"])
        assert "can no longer be refreshed by trigger" in log
        assert "column(s) price of" in log
        assert mv_triggers(project, "price_total") == []

        run_dbt(["run"])
        assert len(mv_triggers(project, "price_total")) == triggers_per_upstream()
        project.run_sql(f"insert into {s}.prices values ('d', 1, 100)")
        assert rows(project, f"select total from {s}.price_total") == [(105.5,)]


@requires_triggers
class TestMaterializedViewIncrementalFullRefreshNewColumn:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "events.sql": """
{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert') }}
select * {% if var('extra', false) %}, 'x' as note{% endif %}
from (values (1, 10), (2, 20)) as t(id, v)
""",
            "event_totals.sql": """
{{ config(materialized='materialized_view') }}
select sum(v) as total from {{ ref('events') }}
""",
        }

    def test_full_refresh_with_new_column_keeps_triggers(self, project):
        run_dbt(["run"])
        run_dbt(["run", "-s", "events", "--full-refresh", "--vars", "extra: true"])
        s = project.test_schema
        assert len(mv_triggers(project, "event_totals")) == triggers_per_upstream()
        assert rows(project, f"select note from {s}.events limit 1") == [("x",)]
        project.run_sql(f"insert into {s}.events values (3, 5, 'y')")
        assert rows(project, f"select total from {s}.event_totals") == [(35,)]


@requires_triggers
class TestMaterializedViewForeignKeyUpstream:
    """A table with a foreign key is rebuilt under its own name, never renamed. When views
    watch it, dbt builds beside it and reloads it in place, keeping their triggers; if the
    columns changed incompatibly it detaches them and drops and recreates the table."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "parent.sql": "{{ config(materialized='table') }} select 1 as id",
            "child.sql": """
-- depends_on: {{ ref('parent') }}
{{ config(materialized='table') }}
select 1 as parent_id, 5 as amount
""",
            "child_total.sql": "{{ config(materialized='materialized_view') }} select sum(amount) as total from {{ ref('child') }}",
            "schema.yml": """
version: 2
models:
  - name: parent
    config:
      contract: {enforced: true}
    columns:
      - {name: id, data_type: int, constraints: [{type: primary_key}]}
  - name: child
    config:
      contract: {enforced: true}
    columns:
      - name: parent_id
        data_type: int
        constraints: [{type: foreign_key, to: ref('parent'), to_columns: [id]}]
      - {name: amount, data_type: int}
""",
        }

    def test_rebuild_keeps_triggers(self, project):
        run_dbt(["run"])
        s = project.test_schema
        assert len(mv_triggers(project, "child_total")) == triggers_per_upstream()
        project.run_sql(f"insert into {s}.child values (1, 10)")
        assert rows(project, f"select total from {s}.child_total") == [(15,)]

        # Same columns: reloaded in place, the triggers stay and refresh the view
        run_dbt(["run", "-s", "child"])
        assert len(mv_triggers(project, "child_total")) == triggers_per_upstream()
        assert rows(project, f"select total from {s}.child_total") == [(5,)]
        project.run_sql(f"insert into {s}.child values (1, 1)")
        assert rows(project, f"select total from {s}.child_total") == [(6,)]

        # A retyped column: detached with a warning, then rebuilt under the same name
        write_file(
            "-- depends_on: {{ ref('parent') }}\n{{ config(materialized='table') }}\n"
            "select 1 as parent_id, 5::bigint as amount",
            project.project_root,
            "models",
            "child.sql",
        )
        write_file(
            open(os.path.join(project.project_root, "models", "schema.yml"))
            .read()
            .replace("{name: amount, data_type: int}", "{name: amount, data_type: bigint}"),
            project.project_root,
            "models",
            "schema.yml",
        )
        _, log = run_dbt_and_capture(["run", "-s", "child"])
        assert "can no longer be refreshed by trigger" in log
        assert "child_total" in log
        assert mv_triggers(project, "child_total") == []

        run_dbt(["run", "-s", "child_total"])
        assert len(mv_triggers(project, "child_total")) == triggers_per_upstream()
        project.run_sql(f"insert into {s}.child values (1, 1)")
        assert rows(project, f"select total from {s}.child_total") == [(6,)]


@pytest.mark.skipif(HAS_TRIGGERS, reason="checks the error on DuckDB < 2.0")
class TestMaterializedViewNeedsDuckDB2:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "base.sql": "{{ config(materialized='table') }} select 1 as id",
            "mv.sql": "{{ config(materialized='materialized_view') }} select * from {{ ref('base') }}",
        }

    def test_old_duckdb_errors(self, project):
        results = run_dbt(["run"], expect_pass=False)
        failed = [r for r in results if r.status == "error"]
        assert len(failed) == 1
        assert "requires DuckDB >= 2.0" in failed[0].message


# ---------------------------------------------------------------------------------------
# refresh x refresh_strategy
# ---------------------------------------------------------------------------------------

ORDER_TOTALS_BY_CUSTOMER_SQL = """
{{ config(materialized='materialized_view') }}
select o.customer_id, sum(o.amount) as total, count(*) as n
from {{ source('raw', 'orders') }} o
group by all
"""

ORDER_TOTALS_BY_CUSTOMER_QUERY = """
select o.customer_id, sum(o.amount) as total, count(*) as n
from {schema}.orders o group by all
"""


def combination_config(refresh, strategy):
    config = {"refresh": refresh, "refresh_strategy": strategy}
    if refresh == "keyed":
        config["refresh_key"] = "customer_id"
    return config


def assert_triggers_are(project, mv_name, upstream_count, strategy, schema=None):
    """The view has exactly its strategy's triggers on every upstream, nothing left over."""
    schema = schema or project.test_schema
    triggers = mv_triggers(project, mv_name, schema)
    assert len(triggers) == upstream_count * triggers_per_upstream(strategy)
    assert sorted({n for _, n in triggers}) == expected_trigger_names(schema, mv_name, strategy)


def _make_combination_test(refresh, strategy):
    @requires_triggers
    class _Test(BaseMaterializedView):
        mv_sql = mv_config(order_totals_keyed_sql, **combination_config(refresh, strategy))

        def test_combination_stays_exact(self, project):
            s = project.test_schema
            assert_triggers_are(project, "order_totals", 3, strategy)
            for _, sql in rows(
                project,
                f"select trigger_name, sql from duckdb_triggers() "
                f"where starts_with(trigger_name, 'dbt_mv:{s}:order_totals:') and table_name = 'orders'",
            ):
                assert ("__dbt_keys" in sql) == (refresh == "keyed")
                assert ("MERGE INTO" in sql) == (strategy == "merge")

            exercise_dml(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(
                f"update {s}.regions set region_name = 'Norte' where region_code = 'north'"
            )
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(f"update {s}.customers set customer_id = 4 where customer_id = 2")
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
            project.run_sql(f"delete from {s}.customers where customer_id = 1")
            assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)

    _Test.__name__ = _Test.__qualname__ = (
        f"TestMaterializedView{refresh.title()}{strategy.title().replace('+', '').replace('Insert', 'insert')}"
    )
    return _Test


for _refresh in ("full", "keyed"):
    for _strategy in STRATEGIES:
        _cls = _make_combination_test(_refresh, _strategy)
        globals()[_cls.__name__] = _cls
del _cls, _refresh, _strategy


# ---------------------------------------------------------------------------------------
# Keyed refresh: NULL keys and composite keys
# ---------------------------------------------------------------------------------------


class BaseKeyedNullKey:
    """A keyed view whose key column gets NULLs. The triggers match keys with
    `is not distinct from`; with `=` a NULL key would never match its old row."""

    strategy = DEFAULT_STRATEGY

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "totals.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL,
                refresh="keyed",
                refresh_key="customer_id",
                refresh_strategy=cls.strategy,
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project):
        create_sources(project)
        run_dbt(["run"])

    def null_rows(self, project):
        return rows(
            project, f"select total, n from {project.test_schema}.totals where customer_id is null"
        )

    def test_null_keys(self, project):
        s = project.test_schema
        assert_triggers_are(project, "totals", 1, self.strategy)
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)

        # A new NULL key, then more rows for the existing NULL key
        project.run_sql(f"insert into {s}.orders values (10, null, 4), (11, null, 6)")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(10, 2)]
        project.run_sql(f"insert into {s}.orders values (12, null, 1)")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(11, 3)]

        # A row's key moves to NULL and back
        project.run_sql(f"update {s}.orders set customer_id = null where order_id = 1")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(21, 4)]
        project.run_sql(f"update {s}.orders set customer_id = 1 where order_id = 1")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(11, 3)]

        # A value-only update of NULL-key rows
        project.run_sql(f"update {s}.orders set amount = amount + 1 where customer_id is null")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == [(14, 3)]

        # Every NULL-key row deleted: the NULL group goes away
        project.run_sql(f"delete from {s}.orders where customer_id is null")
        assert_mv_current(project, "totals", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert self.null_rows(project) == []


@requires_triggers
class TestMaterializedViewKeyedNullKeyDeleteInsert(BaseKeyedNullKey):
    strategy = "delete+insert"


@requires_triggers
class TestMaterializedViewKeyedNullKeyMerge(BaseKeyedNullKey):
    strategy = "merge"


composite_sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: sales
"""

SALES_BY_CUSTOMER_CHANNEL_SQL = """
{{ config(materialized='materialized_view') }}
select customer_id, channel, sum(amount) as total, count(*) as n
from {{ source('raw', 'sales') }}
group by all
"""

SALES_BY_CUSTOMER_CHANNEL_QUERY = """
select customer_id, channel, sum(amount) as total, count(*) as n
from {schema}.sales group by all
"""


class BaseKeyedCompositeKey:
    """A keyed view with a two-column refresh_key."""

    strategy = DEFAULT_STRATEGY

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": composite_sources_yml,
            "sales_totals.sql": mv_config(
                SALES_BY_CUSTOMER_CHANNEL_SQL,
                refresh="keyed",
                refresh_key=["customer_id", "channel"],
                refresh_strategy=cls.strategy,
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project):
        s = project.test_schema
        project.run_sql(
            f"create table {s}.sales (sale_id int, customer_id int, channel varchar, amount int)"
        )
        project.run_sql(
            f"insert into {s}.sales values "
            "(1, 1, 'web', 10), (2, 1, 'web', 20), (3, 1, 'store', 5), "
            "(4, 2, 'web', 7), (5, 2, 'store', 3)"
        )
        run_dbt(["run"])

    def total_for(self, project, customer_id, channel):
        return rows(
            project,
            f"select total, n from {project.test_schema}.sales_totals "
            f"where customer_id = {customer_id} and channel = '{channel}'",
        )

    def test_composite_key(self, project):
        s = project.test_schema
        query = SALES_BY_CUSTOMER_CHANNEL_QUERY
        assert_triggers_are(project, "sales_totals", 1, self.strategy)
        for _, sql in rows(
            project,
            f"select trigger_name, sql from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{s}:sales_totals:')",
        ):
            assert "__dbt_keys" in sql
        assert_mv_current(project, "sales_totals", query)

        # New rows: one for an existing pair, two in one statement for a new pair
        project.run_sql(
            f"insert into {s}.sales values (6, 1, 'web', 1), (7, 3, 'web', 2), (8, 3, 'web', 5)"
        )
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 3, "web") == [(7, 2)]

        # Only the channel changes: (1, web) -> (1, store), customer_id stays
        project.run_sql(f"update {s}.sales set channel = 'store' where sale_id = 2")
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 1, "web") == [(11, 2)]
        assert self.total_for(project, 1, "store") == [(25, 2)]

        # Only the customer changes: (2, store) -> (1, store), channel stays
        project.run_sql(f"update {s}.sales set customer_id = 1 where sale_id = 5")
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 2, "store") == []
        assert self.total_for(project, 1, "store") == [(28, 3)]

        # Delete a whole key pair; rows sharing one of its columns stay
        project.run_sql(f"delete from {s}.sales where customer_id = 1 and channel = 'web'")
        assert_mv_current(project, "sales_totals", query)
        assert self.total_for(project, 1, "web") == []
        assert self.total_for(project, 1, "store") == [(28, 3)]
        assert self.total_for(project, 2, "web") == [(7, 1)]


@requires_triggers
class TestMaterializedViewKeyedCompositeKeyDeleteInsert(BaseKeyedCompositeKey):
    strategy = "delete+insert"


@requires_triggers
class TestMaterializedViewKeyedCompositeKeyMerge(BaseKeyedCompositeKey):
    strategy = "merge"


@requires_triggers
class TestMaterializedViewDefaultStrategy(BaseMaterializedView):
    def test_default_strategy_is_delete_insert(self, project):
        assert_triggers_are(project, "order_totals", 2, DEFAULT_STRATEGY)


@requires_triggers
def test_same_event_triggers_fire_in_name_order():
    """delete+insert relies on DuckDB firing same-event triggers in name order (observed,
    not documented): '1_delete' must run before '2_insert'. Create them in reverse."""
    con = duckdb.connect()
    con.execute("create table src (k int)")
    con.execute("create table log (seq int, name varchar)")
    con.execute("create sequence seq")
    names = [
        "dbt_mv:s:b:insert:2_insert",
        "dbt_mv:s:b:insert:1_delete",
        "dbt_mv:s:a:insert:2_insert",
        "dbt_mv:s:a:insert:1_delete",
    ]
    for name in names:
        con.execute(
            f"""create trigger "{name}" after insert on src for each statement
            insert into log select nextval('seq'), '{name}'"""
        )
    con.execute("insert into src values (1)")
    fired = [r[0] for r in con.execute("select name from log order by seq").fetchall()]
    assert fired == sorted(names)


# ---------------------------------------------------------------------------------------
# Several views on one upstream
# ---------------------------------------------------------------------------------------


class BaseSharedUpstream:
    """Two views on the same source table, built one after the other."""

    strategy_a = DEFAULT_STRATEGY
    strategy_b = DEFAULT_STRATEGY

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "totals_a.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy=cls.strategy_a
            ),
            "totals_b.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL,
                refresh="keyed",
                refresh_key="customer_id",
                refresh_strategy=cls.strategy_b,
            ),
        }

    @pytest.fixture(scope="class", autouse=True)
    @classmethod
    def built(cls, project):
        create_sources(project)
        run_dbt(["run", "-s", "totals_a"])
        both_merge = cls.strategy_a == cls.strategy_b == "merge"
        cls.results_b = run_dbt(
            ["run", "-s", "totals_b"],
            expect_pass=not both_merge,
        )

    def assert_both_exact(self, project):
        assert_triggers_are(project, "totals_a", 1, self.strategy_a)
        assert_triggers_are(project, "totals_b", 1, self.strategy_b)
        for mv in ("totals_a", "totals_b"):
            exercise_dml(project, mv, ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert_mv_current(project, "totals_a", ORDER_TOTALS_BY_CUSTOMER_QUERY)


@requires_triggers
class TestMaterializedViewSharedUpstreamDeleteInsert(BaseSharedUpstream):
    strategy_a = strategy_b = "delete+insert"

    def test_both_stay_exact(self, project):
        assert self.results_b[0].status == "success"
        self.assert_both_exact(project)


@requires_triggers
class TestMaterializedViewSharedUpstreamMixed(BaseSharedUpstream):
    strategy_a, strategy_b = "merge", "delete+insert"

    def test_both_stay_exact(self, project):
        assert self.results_b[0].status == "success"
        self.assert_both_exact(project)


@requires_triggers
class TestMaterializedViewSharedUpstreamMerge(BaseSharedUpstream):
    strategy_a = strategy_b = "merge"

    def test_two_merge_views(self, project):
        # The second merge view is refused at build time, naming the first, instead of
        # breaking every write to the shared upstream on DuckDB 2.0.x.
        result = self.results_b[0]
        assert result.status == "error"
        assert "refresh_strategy='merge' can't share upstream" in result.message
        assert "totals_a" in result.message
        assert "refresh_strategy='delete+insert'" in result.message
        assert mv_triggers(project, "totals_b") == []
        assert_triggers_are(project, "totals_a", 1, "merge")
        exercise_dml(project, "totals_a", ORDER_TOTALS_BY_CUSTOMER_QUERY)


# ---------------------------------------------------------------------------------------
# Switching refresh / refresh_strategy on an existing view
# ---------------------------------------------------------------------------------------


@requires_triggers
class TestMaterializedViewSwitchStrategy:
    """Rebuild one view through every refresh x refresh_strategy setting while a second
    view shares its upstream; each rebuild must leave exactly the new triggers."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "switching.sql": mv_config(ORDER_TOTALS_BY_CUSTOMER_SQL),
            # The neighbour keeps the version's default strategy, which can always share
            # an upstream with any one other view.
            "neighbour.sql": mv_config(
                ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="delete+insert"
            ),
        }

    def test_switching(self, project):
        create_sources(project)
        run_dbt(["run"])
        neighbour_before = mv_triggers(project, "neighbour")
        assert_triggers_are(project, "neighbour", 1, "delete+insert")

        sequence = [
            ("full", "merge"),
            ("full", "delete+insert"),
            ("full", "merge"),
            ("keyed", "merge"),
            ("keyed", "delete+insert"),
            ("keyed", "merge"),
            ("full", "delete+insert"),
            ("keyed", "delete+insert"),
            ("full", "delete+insert"),
        ]
        s = project.test_schema
        for i, (refresh, strategy) in enumerate(sequence):
            write_file(
                mv_config(ORDER_TOTALS_BY_CUSTOMER_SQL, **combination_config(refresh, strategy)),
                project.project_root,
                "models",
                "switching.sql",
            )
            run_dbt(["run", "-s", "switching"])
            assert_triggers_are(project, "switching", 1, strategy)
            assert mv_triggers(project, "neighbour") == neighbour_before

            project.run_sql(f"insert into {s}.orders values ({100 + i}, {i % 3 + 1}, {i})")
            project.run_sql(f"update {s}.orders set customer_id = 9 where order_id = {100 + i}")
            project.run_sql(f"delete from {s}.orders where order_id = 1")
            for mv in ("switching", "neighbour"):
                assert_mv_current(project, mv, ORDER_TOTALS_BY_CUSTOMER_QUERY)

        exercise_dml(project, "switching", ORDER_TOTALS_BY_CUSTOMER_QUERY)
        assert_mv_current(project, "neighbour", ORDER_TOTALS_BY_CUSTOMER_QUERY)


# ---------------------------------------------------------------------------------------
# Trigger names
# ---------------------------------------------------------------------------------------


@requires_triggers
class TestMaterializedViewTriggerNamesDontCollide:
    """Schema 'X_a__b' + view 'c' and schema 'X_a' + view 'b__c' used to share trigger names
    (dbt_mv__X_a__b__c__<event>), so rebuilding one dropped the other's triggers."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "c.sql": "{{ config(materialized='materialized_view', schema='a__b') }}"
            " select customer_id, sum(amount) as total from {{ source('raw', 'orders') }} group by all",
            "b__c.sql": "{{ config(materialized='materialized_view', schema='a') }}"
            " select customer_id, sum(amount) as total from {{ source('raw', 'orders') }} group by all",
        }

    def test_rebuilding_one_keeps_the_other(self, project):
        create_sources(project)
        run_dbt(["run"])
        s = project.test_schema
        schema_c, schema_bc = f"{s}_a__b", f"{s}_a"
        assert_triggers_are(project, "c", 1, DEFAULT_STRATEGY, schema=schema_c)
        assert_triggers_are(project, "b__c", 1, DEFAULT_STRATEGY, schema=schema_bc)

        run_dbt(["run", "-s", "c"])
        assert_triggers_are(project, "c", 1, DEFAULT_STRATEGY, schema=schema_c)
        assert_triggers_are(project, "b__c", 1, DEFAULT_STRATEGY, schema=schema_bc)

        project.run_sql(f"insert into {s}.orders values (9, 5, 50)")
        query = f"select customer_id, sum(amount) from {s}.orders group by all"
        assert rows(project, f"select * from {schema_c}.c") == rows(project, query)
        assert rows(project, f'select * from {schema_bc}."b__c"') == rows(project, query)


@requires_triggers
class TestMaterializedViewConcurrentMergeViews:
    """Four merge views on one upstream built in one run with 4 threads. The builds can't
    see each other's uncommitted triggers, so they coordinate through the
    adapter: exactly one keeps the upstream, the others fail before building anything,
    and the upstream stays writable."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            **{
                f"merge_{i}.sql": mv_config(ORDER_TOTALS_BY_CUSTOMER_SQL, refresh_strategy="merge")
                for i in range(4)
            },
        }

    def test_concurrent_merge_views(self, project):
        create_sources(project)
        results = run_dbt(["run", "--threads", "4"], expect_pass=False)
        attached = [f"merge_{i}" for i in range(4) if mv_triggers(project, f"merge_{i}")]
        assert len(attached) == 1
        failed = [r for r in results if r.status == "error"]
        assert len(failed) == 3
        for r in failed:
            assert "refresh_strategy='merge' can't share upstream" in r.message
            # A loser that starts after the winner committed finds its triggers in the
            # catalog instead of the adapter claim, so "built by this dbt run" may be absent
            assert attached[0] in r.message
        for mv in attached:
            assert_triggers_are(project, mv, 1, "merge")

        # What decides whether a finished merge view keeps its claim
        s = project.test_schema
        with project.adapter.connection_named("claim_check"):
            assert project.adapter._mv_manager._merge_triggers_committed(
                project.database, f"dbt_mv:{s}:{attached[0]}:"
            )
            loser = next(f"merge_{i}" for i in range(4) if f"merge_{i}" != attached[0])
            assert not project.adapter._mv_manager._merge_triggers_committed(
                project.database, f"dbt_mv:{s}:{loser}:"
            )

        s = project.test_schema
        project.run_sql(f"insert into {s}.orders values (99, 1, 1)")
        project.run_sql(f"delete from {s}.orders where order_id = 2")
        for mv in attached:
            assert_mv_current(project, mv, ORDER_TOTALS_BY_CUSTOMER_QUERY)


@requires_triggers
class TestMaterializedViewLegacyTriggerNames(BaseMaterializedView):
    """Pre-release builds named triggers dbt_mv__<schema>__<view>__<event>; a rebuild
    removes them so they don't keep refreshing next to the new ones."""

    def test_rebuild_drops_legacy_triggers(self, project):
        s = project.test_schema
        for event in ("insert", "update", "delete"):
            project.run_sql(
                f'create trigger "dbt_mv__{s}__order_totals__{event}" after {event} '
                f"on {s}.orders for each statement delete from {s}.order_totals"
            )
        legacy = f"select count(*) from duckdb_triggers() where starts_with(trigger_name, 'dbt_mv__{s}__order_totals__')"
        assert project.run_sql(legacy, fetch="one")[0] == 3

        run_dbt(["run", "-s", "order_totals"])
        assert project.run_sql(legacy, fetch="one")[0] == 0
        assert_triggers_are(project, "order_totals", 2, DEFAULT_STRATEGY)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewSwitchToTableLookup(BaseMaterializedView):
    """The rebuild path drops the triggers that maintained the relation (current and legacy
    names) and keeps the ones on it that refresh other views."""

    def test_switch_to_table_then_watch_it(self, project):
        s = project.test_schema
        project.run_sql(
            f'create trigger "dbt_mv__{s}__order_totals__insert" after insert '
            f"on {s}.orders for each statement delete from {s}.order_totals"
        )
        any_for = (
            "select count(*) from duckdb_triggers() where trigger_name like 'dbt_mv%order_totals%'"
        )
        assert project.run_sql(any_for, fetch="one")[0] == 2 * triggers_per_upstream() + 1

        write_file(
            order_totals_full_sql.replace("materialized_view", "table"),
            project.project_root,
            "models",
            "order_totals.sql",
        )
        run_dbt(["run", "-s", "order_totals"])
        assert project.run_sql(any_for, fetch="one")[0] == 0

        top_query = f"select region_code, total * 10 as scaled from {s}.order_totals"
        write_file(
            "{{ config(materialized='materialized_view') }}\n"
            "select region_code, total * 10 as scaled from {{ ref('order_totals') }}",
            project.project_root,
            "models",
            "scaled_totals.sql",
        )
        run_dbt(["run", "-s", "scaled_totals"])
        before = mv_triggers(project, "scaled_totals")
        assert {t for t, _ in before} == {"order_totals"}

        project.run_sql(f"insert into {s}.orders values (5, 2, 100)")
        _, logs = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "Reloading" in logs and "in place" in logs
        assert mv_triggers(project, "scaled_totals") == before
        assert_mv_current(project, "scaled_totals", top_query)


@requires_triggers
class TestMaterializedViewTrailingSemicolon(BaseMaterializedView):
    mv_sql = order_totals_full_sql.rstrip() + ";  -- a trailing comment\n\n"

    def test_trailing_semicolon(self, project):
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewUpstreamConstraintChange(BaseMaterializedView):
    """Same columns but different constraints: swap and detach, not reload."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": cls.mv_sql,
            "schema.yml": """
version: 2
models:
  - name: customers
    config:
      contract: {enforced: true}
    columns:
      - {name: customer_id, data_type: integer}
      - {name: region_code, data_type: varchar}
""",
        }

    def test_constraint_change_detaches(self, project):
        s = project.test_schema
        run_dbt(["run", "-s", "customers"])
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()

        write_file(
            """
version: 2
models:
  - name: customers
    config:
      contract: {enforced: true}
    columns:
      - {name: customer_id, data_type: integer, constraints: [{type: not_null}]}
      - {name: region_code, data_type: varchar}
""",
            project.project_root,
            "models",
            "schema.yml",
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "column(s) customer_id of" in log
        assert mv_triggers(project, "order_totals") == []
        not_null = project.run_sql(
            f"select count(*) from duckdb_constraints() where schema_name = '{s}' "
            "and table_name = 'customers' and constraint_type = 'NOT NULL'",
            fetch="one",
        )
        assert not_null[0] == 1

        run_dbt(["run", "-s", "order_totals"])
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewSyncAllColumnsUpstream:
    """on_schema_change='sync_all_columns' can't drop a column of a table with triggers;
    dbt detaches the dependent views first, with a warning."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "events.sql": """
{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert', on_schema_change='sync_all_columns') }}
select * from (values (1, 10, 'x'), (2, 20, 'y')) as t(id, v, extra)
""",
            "event_totals.sql": "{{ config(materialized='materialized_view') }} select sum(v) as total from {{ ref('events') }}",
        }

    def test_dropping_a_column_detaches(self, project):
        run_dbt(["run"])
        s = project.test_schema
        assert len(mv_triggers(project, "event_totals")) == triggers_per_upstream()

        write_file(
            """
{{ config(materialized='incremental', unique_key='id', incremental_strategy='delete+insert', on_schema_change='sync_all_columns') }}
select * from (values (1, 10), (3, 30)) as t(id, v)
""",
            project.project_root,
            "models",
            "events.sql",
        )
        _, log = run_dbt_and_capture(["run", "-s", "events"])
        assert "sync_all_columns" in log and "event_totals" in log
        assert mv_triggers(project, "event_totals") == []
        assert [c[0] for c in project.run_sql(f"describe {s}.events", fetch="all")] == ["id", "v"]

        run_dbt(["run", "-s", "event_totals"])
        project.run_sql(f"insert into {s}.events values (4, 40)")
        assert rows(project, f"select total from {s}.event_totals") == [(100,)]


keyed_with_promos_sources_yml = """
version: 2
sources:
  - name: raw
    schema: "{{ target.schema }}"
    tables:
      - name: orders
      - name: regions
      - name: promos
"""

# promos has a customer_id column, but the view uses it for a global count: a promo for
# customer 1 changes every customer's row, so promos must not get keyed triggers.
keyed_with_promos_sql = """
{{ config(materialized='materialized_view', refresh='keyed', refresh_key='customer_id',
          refresh_key_upstreams=var('keyed_upstreams', none)) }}
select o.customer_id, sum(o.amount) as total, (select count(*) from {{ source('raw', 'promos') }}) as promos,
       (select count(*) from {{ source('raw', 'regions') }}) as regions
from {{ source('raw', 'orders') }} o
group by all
"""

KEYED_WITH_PROMOS_QUERY = """
select o.customer_id, sum(o.amount) as total, (select count(*) from {schema}.promos) as promos,
       (select count(*) from {schema}.regions) as regions
from {schema}.orders o group by all
"""


@requires_triggers
class TestMaterializedViewRefreshKeyUpstreams:
    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {"sources.yml": keyed_with_promos_sources_yml, "totals.sql": keyed_with_promos_sql}

    def keyed_tables(self, project):
        return {
            table
            for table, sql in rows(
                project,
                "select table_name, sql from duckdb_triggers() "
                f"where starts_with(trigger_name, 'dbt_mv:{project.test_schema}:totals:')",
            )
            if "__dbt_keys" in sql
        }

    def test_refresh_key_upstreams(self, project):
        create_sources(project)
        s = project.test_schema
        project.run_sql(f"create table {s}.promos (promo_id int, customer_id int)")

        # Inferred: both tables have customer_id, so both are keyed (the wrong choice here)
        run_dbt(["run"])
        assert self.keyed_tables(project) == {"orders", "promos"}

        # Chosen: only orders is keyed; promos gets full-refresh triggers and stays exact
        run_dbt(["run", "--vars", "keyed_upstreams: ['raw.orders']"])
        assert self.keyed_tables(project) == {"orders"}
        project.run_sql(f"insert into {s}.promos values (1, 1)")
        assert_mv_current(project, "totals", KEYED_WITH_PROMOS_QUERY)
        project.run_sql(f"delete from {s}.regions where region_code = 'east'")
        assert_mv_current(project, "totals", KEYED_WITH_PROMOS_QUERY)
        exercise_dml(project, "totals", KEYED_WITH_PROMOS_QUERY)

        run_dbt(["run", "--vars", "keyed_upstreams: []"])
        assert self.keyed_tables(project) == set()

        results = run_dbt(["run", "--vars", "keyed_upstreams: ['nope']"], expect_pass=False)
        assert "isn't one of its upstreams" in results[0].message
        assert "raw.orders" in results[0].message
        results = run_dbt(["run", "--vars", "keyed_upstreams: ['regions']"], expect_pass=False)
        assert "doesn't have the refresh_key column(s) customer_id" in results[0].message


# ---------------------------------------------------------------------------------------
# dbt's materialized view flow: refresh, alter, rebuild, on_configuration_change
# ---------------------------------------------------------------------------------------


def order_totals_with(**config):
    """order_totals_full_sql with extra config, written as a model file."""
    args = "".join(f", {k}={v!r}" for k, v in config.items())
    return order_totals_full_sql.replace(
        "config(materialized='materialized_view')",
        f"config(materialized='materialized_view'{args})",
    )


def add_marker(project):
    """A row no trigger would write: it survives until the view's table is rebuilt (no
    upstream writes happen in between)."""
    project.run_sql(f"insert into {project.test_schema}.order_totals values ('marker', -1, -1)")


def has_marker(project):
    return rows(
        project,
        f"select count(*) from {project.test_schema}.order_totals where region_code = 'marker'",
    ) == [(1,)]


def catalog_type(project, name):
    catalog = run_dbt(["docs", "generate"])
    return catalog.nodes[f"model.test.{name}"].metadata.type


def write_model(project, name, sql):
    write_file(sql, project.project_root, "models", f"{name}.sql")


@requires_triggers
class TestMaterializedViewNoOpRun(BaseMaterializedView):
    """Rebuilds, alters, continue / fail and --full-refresh are covered by the
    dbt-tests-adapter suites at the end of this file; an unchanged view keeps its table."""

    def test_unchanged_view_keeps_its_table(self, project):
        (version,) = mv_versions(project, "order_totals")
        add_marker(project)
        run_dbt(["run", "-s", "order_totals"])
        assert has_marker(project)
        assert mv_versions(project, "order_totals") == {version}


select_star_sql = """
{{ config(materialized='materialized_view') }}
select * from {{ ref('customers') }}
"""


@requires_triggers
class TestMaterializedViewUpstreamColumnsChange:
    """The model SQL is unchanged, but `select *` now returns a new upstream column: dbt
    sees the columns changed and rebuilds the view."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"customers.sql": customers_sql, "everyone.sql": select_star_sql}

    def test_new_upstream_column_rebuilds(self, project):
        s = project.test_schema
        run_dbt(["run"])
        write_model(project, "customers", customers_new_column_sql)
        run_dbt(["run"])
        assert [
            c for (c,) in rows(project, f"select column_name from (describe {s}.everyone)")
        ] == sorted(["extra", "customer_id", "region_code"])
        assert_mv_current(project, "everyone", "select * from {schema}.customers")
        project.run_sql(
            f"insert into {s}.customers by name select 4 as customer_id, 'west' as region_code, 1 as extra"
        )
        assert_mv_current(project, "everyone", "select * from {schema}.customers")


@requires_triggers
class TestMaterializedViewSwitchAway(BaseMaterializedView):
    """Switching to another materialization drops the view's triggers, so upstream writes
    keep working and nothing writes into the new relation."""

    def test_switch_to_view_incremental_table(self, project):
        s = project.test_schema

        def model_sql(materialized):
            return order_totals_full_sql.replace("materialized_view", materialized)

        for materialized in (
            "view",
            "materialized_view",
            "incremental",
            "materialized_view",
            "table",
        ):
            write_model(project, "order_totals", model_sql(materialized))
            run_dbt(["run", "-s", "order_totals"])
            is_mv = materialized == "materialized_view"
            assert bool(mv_triggers(project, "order_totals")) == is_mv
            assert catalog_type(project, "order_totals") == (
                "MATERIALIZED VIEW"
                if is_mv
                else "VIEW"
                if materialized == "view"
                else "BASE TABLE"
            )
            project.run_sql(f"insert into {s}.orders values (50, 1, 1)")
            project.run_sql(f"delete from {s}.orders where order_id = 50")
            if materialized != "incremental":
                assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


watched_customers_as_mv_sql = """
{{ config(materialized='materialized_view') }}
select row_number() over () as customer_id, region_code from {{ source('raw', 'regions') }}
"""


@requires_triggers
class TestMaterializedViewWatchedTableCantBecomeOne(BaseMaterializedView):
    """A table that a materialized view reads can't become a materialized_view: that would
    chain them, and DuckDB won't rename a table with triggers anyway."""

    def test_switching_a_watched_table_fails_clearly(self, project):
        s = project.test_schema
        write_model(project, "customers", watched_customers_as_mv_sql)
        _, out = run_dbt_and_capture(["run", "-s", "customers"], expect_pass=False)
        assert "a materialized_view can't feed another" in out
        assert "order_totals" in out
        # Nothing changed: customers is still a table and order_totals still updates
        assert catalog_type(project, "customers") == "BASE TABLE"
        project.run_sql(f"insert into {s}.orders values (50, 1, 1)")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


# ---------------------------------------------------------------------------------------
# Projects without materialized views
# ---------------------------------------------------------------------------------------

plain_incremental_sql = """
{{ config(materialized='incremental', unique_key='customer_id') }}
select * from {{ ref('customers') }}
"""


@requires_triggers
class TestMaterializedViewLookupsSkippedWithoutViews:
    """With no dbt_mv triggers, each run checks duckdb_triggers() once and the table,
    incremental, seed and catalog paths skip their per-relation lookups."""

    @pytest.fixture(scope="class")
    def models(self):
        return {"customers.sql": customers_sql, "inc.sql": plain_incremental_sql}

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"seed_rows.csv": "id,name\n1,a\n2,b\n"}

    def test_one_lookup_per_run(self, project):
        for args in (
            ["seed"],
            ["run"],
            ["run"],
            ["seed", "--full-refresh"],
            ["run", "--full-refresh"],
            ["docs", "generate"],
        ):
            _, log = run_dbt_and_capture(["--debug", *args])
            assert log.count("duckdb_triggers()") == 1, args


@requires_triggers
class TestMaterializedViewMissingTriggersRebuild(BaseMaterializedView):
    """Writes made while a trigger was missing never reached the view, so a view with an
    incomplete set of triggers is rebuilt, not just re-attached."""

    def test_missing_triggers_rebuild(self, project):
        s = project.test_schema
        for table, name in rows(
            project,
            "select table_name, trigger_name from duckdb_triggers() "
            f"where starts_with(trigger_name, 'dbt_mv:{s}:order_totals:insert:') "
            "and table_name = 'orders'",
        ):
            project.run_sql(f'drop trigger "{name}" on {s}.{table}')
        project.run_sql(f"insert into {s}.orders values (9, 1, 1000)")
        with pytest.raises(AssertionError):
            assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "some of its triggers are missing" in log
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


def mv_index_count(project, name):
    return rows(
        project,
        f"select count(*) from duckdb_indexes() where schema_name = '{project.test_schema}' "
        f"and table_name = '{name}'",
    )[0][0]


@requires_triggers
class TestMaterializedViewIndexChange(BaseMaterializedView):
    """Adding, changing or removing indexes applies without rebuilding the table."""

    def test_index_changes_apply(self, project):
        assert mv_index_count(project, "order_totals") == 0
        add_marker(project)

        write_model(
            project, "order_totals", order_totals_with(indexes=[{"columns": ["region_code"]}])
        )
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "its refresh settings or indexes changed" in log
        assert mv_index_count(project, "order_totals") == 1
        assert has_marker(project)

        write_model(
            project,
            "order_totals",
            order_totals_with(indexes=[{"columns": ["region_code", "total"], "unique": True}]),
        )
        run_dbt(["run", "-s", "order_totals"])
        assert (
            rows(
                project,
                "select sql from duckdb_indexes() "
                f"where schema_name = '{project.test_schema}' and table_name = 'order_totals'",
            )[0][0]
            .lower()
            .startswith("create unique index")
        )
        assert has_marker(project)

        # Unchanged: no-op
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "indexes changed" not in log

        write_model(project, "order_totals", order_totals_full_sql)
        run_dbt(["run", "-s", "order_totals"])
        assert mv_index_count(project, "order_totals") == 0
        assert has_marker(project)
        project.run_sql(
            f"delete from {project.test_schema}.order_totals where region_code = 'marker'"
        )
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


failing_customers_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
{% if var('bad', false) %}union all select 4, 'bad'{% endif %}
"""

checked_regions_sql = """
{{ config(materialized='materialized_view') }}
select customer_id, case when region_code = 'bad' then error('bad region') else region_code end as region_code
from {{ ref('customers') }}
"""


@requires_triggers
class TestMaterializedViewReloadWithoutTransactions:
    """With disable_transactions, a reload whose INSERT fails still rolls back its DELETE."""

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        target = {**dbt_profile_target, "schema": unique_schema, "disable_transactions": True}
        return {"test": {"outputs": {"dev": target}, "target": "dev"}}

    @pytest.fixture(scope="class")
    def models(self):
        return {"customers.sql": failing_customers_sql, "checked_regions.sql": checked_regions_sql}

    def test_failed_reload_keeps_rows(self, project):
        s = project.test_schema
        run_dbt(["run"])
        assert len(mv_triggers(project, "checked_regions")) == triggers_per_upstream()

        # The refresh fired by the reload's INSERT fails, failing the INSERT
        run_dbt(["run", "-s", "customers", "--vars", "{bad: true}"], expect_pass=False)
        assert rows(project, f"select count(*) from {s}.customers") == [(3,)]
        assert rows(project, f"select count(*) from {s}.checked_regions") == [(3,)]
        assert len(mv_triggers(project, "checked_regions")) == triggers_per_upstream()

        run_dbt(["run"])
        project.run_sql(f"insert into {s}.customers values (5, 'west')")
        assert rows(project, f"select count(*) from {s}.checked_regions") == [(4,)]


fk_parent_schema_yml = """
version: 2
models:
  - name: parent
    config:
      contract: {enforced: true}
    columns:
      - {name: id, data_type: int, constraints: [{type: primary_key}]}
  - name: other_parent
    config:
      contract: {enforced: true}
    columns:
      - {name: id, data_type: int, constraints: [{type: primary_key}]}
  - name: child
    config:
      contract: {enforced: true}
    columns:
      - name: parent_id
        data_type: int
        constraints: [{type: foreign_key, to: ref('parent'), to_columns: [id]}]
      - {name: amount, data_type: int}
"""

fk_models = {
    "parent.sql": "{{ config(materialized='table') }} select 1 as id",
    "other_parent.sql": "{{ config(materialized='table') }} select 1 as id",
    "child.sql": """
-- depends_on: {{ ref('parent') }}
-- depends_on: {{ ref('other_parent') }}
{{ config(materialized='table') }}
select 1 as parent_id, 5 as amount
""",
    "schema.yml": fk_parent_schema_yml,
}


def child_references(project):
    return rows(
        project,
        "select referenced_table from duckdb_constraints() "
        f"where schema_name = '{project.test_schema}' and table_name = 'child' "
        "and constraint_type = 'FOREIGN KEY'",
    )


@requires_triggers
class TestMaterializedViewForeignKeyParentUpstream:
    """A watched table that another table's foreign key references can't be reloaded with
    DELETE, so dbt detaches its views and rebuilds it the usual way."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            **fk_models,
            "parent_count.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ ref('parent') }}",
        }

    def test_parent_rebuild(self, project):
        s = project.test_schema
        run_dbt(["run"])
        assert len(mv_triggers(project, "parent_count")) == triggers_per_upstream()

        _, log = run_dbt_and_capture(["run", "-s", "parent", "child", "parent_count"])
        assert "is referenced by a foreign key, so it can't be reloaded in place" in log
        assert len(mv_triggers(project, "parent_count")) == triggers_per_upstream()
        assert rows(project, f"select * from {s}.child") == [(1, 5)]
        project.run_sql(f"insert into {s}.parent values (2)")
        assert rows(project, f"select n from {s}.parent_count") == [(2,)]


@requires_triggers
class TestMaterializedViewForeignKeyTargetChange:
    """Pointing a watched table's foreign key at another table is a constraint change."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            **fk_models,
            "child_total.sql": "{{ config(materialized='materialized_view') }} select sum(amount) as total from {{ ref('child') }}",
        }

    def test_target_change_rebuilds(self, project):
        run_dbt(["run"])
        assert child_references(project) == [("parent",)]

        write_file(
            fk_parent_schema_yml.replace("to: ref('parent')", "to: ref('other_parent')"),
            project.project_root,
            "models",
            "schema.yml",
        )
        _, log = run_dbt_and_capture(["run", "-s", "child"])
        assert "The constraints of" in log
        assert child_references(project) == [("other_parent",)]
        assert mv_triggers(project, "child_total") == []


@requires_triggers
class TestMaterializedViewForeignKeyDependentDropWarns:
    """Rebuilding a foreign key parent drops the tables that reference it; views reading
    those tables are detached with a warning, as for any other drop."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            **fk_models,
            "child_total.sql": "{{ config(materialized='materialized_view') }} select sum(amount) as total from {{ ref('child') }}",
        }

    def test_dependent_drop_warns(self, project):
        s = project.test_schema
        run_dbt(["run"])
        assert len(mv_triggers(project, "child_total")) == triggers_per_upstream()

        _, log = run_dbt_and_capture(["run", "-s", "parent", "child"])
        assert "is dropped and rebuilt because it references" in log
        assert "child_total" in log
        assert mv_triggers(project, "child_total") == []

        run_dbt(["run", "-s", "child_total"])
        project.run_sql(f"insert into {s}.child values (1, 1)")
        assert rows(project, f"select total from {s}.child_total") == [(6,)]


def index_signatures(project, table):
    return rows(
        project,
        "select is_unique, expressions from duckdb_indexes() "
        f"where schema_name = '{project.test_schema}' and table_name = '{table}'",
    )


indexed_customers_sql = """
{{ config(materialized='table', indexes=[{'columns': ['customer_id'], 'unique': true}, {'columns': ['region_code']}]) }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""


@requires_triggers
class TestMaterializedViewReloadKeepsIndexes(BaseMaterializedView):
    """A reloaded upstream keeps its indexes: a UNIQUE index created again after the reload
    would fail at commit, and other indexes would pile up."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": indexed_customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_reload_with_indexes(self, project):
        s = project.test_schema
        expected = [(False, "[region_code]"), (True, "[customer_id]")]
        assert index_signatures(project, "customers") == expected
        for _ in range(2):
            _, log = run_dbt_and_capture(["run", "-s", "customers"])
            assert "Reloading" in log
            assert index_signatures(project, "customers") == expected
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()

        # Indexes the model no longer configures are dropped, new ones created
        write_model(
            project,
            "customers",
            indexed_customers_sql.replace(
                "{'columns': ['region_code']}", "{'columns': ['region_code', 'customer_id']}"
            ),
        )
        run_dbt(["run", "-s", "customers"])
        assert index_signatures(project, "customers") == [
            (False, "[region_code, customer_id]"),
            (True, "[customer_id]"),
        ]
        project.run_sql(f"insert into {s}.orders values (9, 3, 1)")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


documented_mv_yml = """
version: 2
models:
  - name: order_totals
    description: Totals by region
    config:
      persist_docs: {relation: true, columns: true}
    columns:
      - name: total
        description: Sum of amounts
"""


@requires_triggers
class TestMaterializedViewPersistDocs(BaseMaterializedView):
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
            "schema.yml": documented_mv_yml,
        }

    def test_comments(self, project):
        s = project.test_schema
        assert rows(
            project,
            f"select comment from duckdb_tables() where schema_name = '{s}' and table_name = 'order_totals'",
        ) == [("Totals by region",)]
        assert rows(
            project,
            f"select comment from duckdb_columns() where schema_name = '{s}' "
            "and table_name = 'order_totals' and column_name = 'total'",
        ) == [("Sum of amounts",)]


@requires_triggers
class TestMaterializedViewDropAfterCommit(BaseMaterializedView):
    """Dropping a materialized_view after the model's commit (switching it to a view drops
    the backup) really drops it."""

    def test_switch_to_view_leaves_no_backup(self, project):
        s = project.test_schema
        write_model(
            project, "order_totals", order_totals_full_sql.replace("materialized_view", "view")
        )
        run_dbt(["run", "-s", "order_totals"])
        assert (
            rows(
                project,
                f"select table_name from duckdb_tables() where schema_name = '{s}' "
                "and table_name like 'order_totals%'",
            )
            == []
        )
        assert mv_triggers(project, "order_totals") == []


@requires_triggers
class TestMaterializedViewUpstreamBecomesView(BaseMaterializedView):
    """A watched table can't be renamed or silently dropped, so switching it to a view
    detaches the views that read it."""

    def test_upstream_to_view(self, project):
        write_model(project, "customers", customers_sql.replace("'table'", "'view'"))
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "is replaced by a view" in log
        assert mv_triggers(project, "order_totals") == []
        project.run_sql(f"insert into {project.test_schema}.orders values (9, 1, 1)")


@requires_triggers
class TestMaterializedViewSourceOverMaterializedView(BaseMaterializedView):
    """A source() pointing at another view's table is chaining too."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml.replace(
                "      - name: regions", "      - name: regions\n      - name: order_totals"
            ),
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_rejected(self, project):
        write_model(
            project,
            "region_count",
            "{{ config(materialized='materialized_view') }} select count(*) as n from {{ source('raw', 'order_totals') }}",
        )
        _, log = run_dbt_and_capture(["run", "-s", "region_count"], expect_pass=False)
        assert "is a materialized_view. Chaining isn't supported" in log


@requires_triggers
class TestMaterializedViewSqlHeaderRejected(BaseMaterializedView):
    def test_sql_header(self, project):
        write_model(
            project,
            "order_totals",
            "{% call set_sql_header(config) %}set threads = 1;{% endcall %}"
            + order_totals_full_sql,
        )
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"], expect_pass=False)
        assert "sql_header isn't supported" in log


@requires_triggers
class TestMaterializedViewKeyedUpstreamWithKeyWarns:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": "{{ config(materialized='table') }} "
            + customers_sql.split("}}", 1)[1],
            "schema.yml": """
version: 2
models:
  - name: customers
    config:
      contract: {enforced: true}
    columns:
      - {name: customer_id, data_type: int, constraints: [{type: primary_key}]}
      - {name: region_code, data_type: varchar}
""",
            "by_customer.sql": "{{ config(materialized='materialized_view', refresh='keyed', refresh_key='customer_id') }} select customer_id, region_code from {{ ref('customers') }}",
        }

    def test_warns(self, project):
        run_dbt(["run", "-s", "customers"])
        _, log = run_dbt_and_capture(["run", "-s", "by_customer"])
        assert "ON CONFLICT DO UPDATE" in log


nocase_regions_sql = """
{{ config(materialized='table') }}
select 1 as id, 'basic'::varchar collate nocase as name
"""


@requires_triggers
class TestMaterializedViewMergeCaseOnlyUpdate:
    """A merge refresh applies an update that only changes the case of a NOCASE value."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "regions.sql": nocase_regions_sql,
            "names.sql": "{{ config(materialized='materialized_view', refresh='keyed', refresh_key='id', refresh_strategy='merge') }} select id, name from {{ ref('regions') }}",
        }

    def test_case_change(self, project):
        s = project.test_schema
        run_dbt(["run"])
        project.run_sql(f"update {s}.regions set name = 'Basic'")
        assert rows(project, f"select name from {s}.names") == [("Basic",)]


@requires_triggers
class TestMaterializedViewUpstreamCollationChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "regions.sql": nocase_regions_sql,
            "names.sql": "{{ config(materialized='materialized_view') }} select id, name from {{ ref('regions') }}",
        }

    def test_collation_change_rebuilds(self, project):
        s = project.test_schema
        run_dbt(["run"])
        write_model(project, "regions", nocase_regions_sql.replace(" collate nocase", ""))
        _, log = run_dbt_and_capture(["run", "-s", "regions"])
        assert "changed type, collation, default or nullability" in log
        assert rows(
            project,
            f"select count(*) from {s}.regions where name = 'BASIC'",
        ) == [(0,)]


@requires_triggers
class TestMaterializedViewContractColumnOrder(BaseMaterializedView):
    """An enforced contract in another column order than the SELECT doesn't rebuild the
    view on every run."""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sources.yml": sources_yml,
            "customers.sql": customers_sql,
            "order_totals.sql": order_totals_full_sql,
            "schema.yml": """
version: 2
models:
  - name: order_totals
    config:
      contract: {enforced: true}
    columns:
      - {name: n, data_type: bigint}
      - {name: total, data_type: hugeint}
      - {name: region_code, data_type: varchar}
""",
        }

    def test_no_rebuild(self, project):
        add_marker_cols = f"insert into {project.test_schema}.order_totals by name select 'marker' as region_code, -1 as total, -1 as n"
        project.run_sql(add_marker_cols)
        _, log = run_dbt_and_capture(["run", "-s", "order_totals"])
        assert "columns changed" not in log
        assert has_marker(project)


@requires_triggers
class TestMaterializedViewSchemaCase(BaseMaterializedView):
    """With the profile's schema in another case than the catalog's, the view is still
    found as a materialized_view and left alone."""

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"quoting": {"database": False, "schema": False, "identifier": False}}

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        target = {**dbt_profile_target, "schema": unique_schema.upper()}
        return {"test": {"outputs": {"dev": target}, "target": "dev"}}

    def test_second_run_keeps_view(self, project):
        add_marker(project)
        run_dbt(["run", "-s", "order_totals"])
        assert has_marker(project)
        write_model(
            project, "order_totals", order_totals_full_sql.replace("materialized_view", "table")
        )
        run_dbt(["run", "-s", "order_totals"])


@requires_triggers
class TestMaterializedViewParallelUpstreamWriters:
    """Two upstream models of one view built in parallel don't conflict."""

    @pytest.fixture(scope="class")
    def models(self):
        upstream = "{{ config(materialized='table') }} select range as id from range(20000)"
        return {
            "left_ids.sql": upstream,
            "right_ids.sql": upstream,
            "pairs.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ ref('left_ids') }} l join {{ ref('right_ids') }} r using (id)",
        }

    def test_parallel(self, project):
        run_dbt(["run"])
        for _ in range(3):
            run_dbt(["run", "-s", "left_ids", "right_ids", "--threads", "4"])
        assert rows(project, f"select n from {project.test_schema}.pairs") == [(20000,)]


@requires_triggers
class TestMaterializedViewReplacedBySeed:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "customers.sql": customers_sql,
            "thing.sql": "{{ config(materialized='materialized_view') }} select customer_id as id from {{ ref('customers') }}",
        }

    def test_seed_replaces_view(self, project):
        run_dbt(["run"])
        os.remove(os.path.join(project.project_root, "models", "thing.sql"))
        write_file("id\n7\n", project.project_root, "seeds", "thing.csv")
        run_dbt(["seed"])
        assert rows(project, f"select id from {project.test_schema}.thing") == [(7,)]
        assert mv_triggers(project, "thing") == []


@requires_triggers
class TestMaterializedViewSeedColumnTypes:
    """A full refresh compares the seed's columns typed as the seed creates them, so a
    remapped `float` column_type doesn't detach the views."""

    @pytest.fixture(scope="class")
    @classmethod
    def project_config_update(cls):
        return {
            "flags": {"duckdb_float_as_double": True},
            "seeds": {"+column_types": {"price": "float"}},
        }

    @pytest.fixture(scope="class")
    @classmethod
    def seeds(cls):
        return {"prices.csv": "item,price\na,1.5\nb,2\n"}

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "price_total.sql": "{{ config(materialized='materialized_view') }} select sum(price) as total from {{ ref('prices') }}",
        }

    def test_full_refresh_reloads(self, project):
        run_dbt(["seed"])
        run_dbt(["run"])
        _, log = run_dbt_and_capture(["seed", "--full-refresh"])
        assert "Reloading" in log
        assert len(mv_triggers(project, "price_total")) == triggers_per_upstream()


@requires_triggers
class TestMaterializedViewDeferredUpstreamRejected:
    """With --defer / --favor-state the model SQL reads another environment's table; its
    triggers would outlive this environment there, so the build is refused."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "customers.sql": "{{ config(materialized='table', alias='customers_' ~ var('env', 'dev')) }} select 1 as customer_id",
            "customer_count.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ ref('customers') }}",
        }

    def test_deferred_upstream(self, project):
        run_dbt(["run", "-s", "customers", "--vars", "{env: prod}"])
        state = os.path.join(project.project_root, "prod_state")
        os.makedirs(state)
        shutil.copy(os.path.join(project.project_root, "target", "manifest.json"), state)

        _, log = run_dbt_and_capture(
            ["run", "-s", "customer_count", "--defer", "--favor-state", "--state", state],
            expect_pass=False,
        )
        assert "deferred" in log
        assert rows(
            project, "select count(*) from duckdb_triggers() where table_name = 'customers_prod'"
        ) == [(0,)]


hooked_customers_sql = """
{{ config(materialized='table',
          post_hook="create unique index if not exists by_hand on {{ this }} (customer_id)") }}
select * from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
"""


@requires_triggers
class TestMaterializedViewReloadKeepsOtherIndexes(BaseMaterializedView):
    """A reload leaves indexes dbt didn't create alone, so a post-hook that creates a UNIQUE
    index if it doesn't exist keeps working."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            "customers.sql": hooked_customers_sql,
            "order_totals.sql": order_totals_full_sql,
        }

    def test_hook_index_kept(self, project):
        for _ in range(2):
            _, log = run_dbt_and_capture(["run", "-s", "customers"])
            assert "Reloading" in log
        assert rows(
            project,
            "select index_name from duckdb_indexes() "
            f"where schema_name = '{project.test_schema}' and table_name = 'customers'",
        ) == [("by_hand",)]


dup_customers_sql = """
{{ config(materialized='table') }}
select * from (values (1, 'north'), (1, 'north'), (2, 'south')) as t(customer_id, region_code)
"""


@requires_triggers
class TestMaterializedViewNewUniqueIndexOnDuplicates:
    """Deduping an upstream and adding a unique index in the same change: the current rows
    violate the index, so the upstream is rebuilt rather than reloaded."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "customers.sql": dup_customers_sql,
            "region_count.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ ref('customers') }}",
        }

    def test_dedupe_with_unique_index(self, project):
        s = project.test_schema
        run_dbt(["run"])
        write_model(
            project,
            "customers",
            "{{ config(materialized='table', indexes=[{'columns': ['customer_id'], 'unique': true}]) }}\n"
            "select distinct * from (values (1, 'north'), (1, 'north'), (2, 'south')) as t(customer_id, region_code)",
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "have duplicates for the new unique index" in log
        assert index_signatures(project, "customers") == [(True, "[customer_id]")]
        assert rows(project, f"select count(*) from {s}.customers") == [(2,)]


@requires_triggers
class TestMaterializedViewIndexOnNewColumn(BaseMaterializedView):
    """A reload that adds a column and an index on it creates the index after the column."""

    def test_index_on_new_column(self, project):
        write_model(
            project,
            "customers",
            customers_new_column_sql.replace(
                "materialized='table'",
                "materialized='table', indexes=[{'columns': ['extra'], 'unique': false}]",
            ),
        )
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "Reloading" in log
        assert index_signatures(project, "customers") == [(False, "[extra]")]
        assert len(mv_triggers(project, "order_totals")) == 2 * triggers_per_upstream()


@requires_triggers
class TestMaterializedViewDeferredThroughEphemeral:
    """The deferral check also covers an upstream reached through an ephemeral model."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "customers.sql": "{{ config(materialized='table', alias='customers_' ~ var('env', 'dev')) }} select 1 as customer_id",
            "eph.sql": "{{ config(materialized='ephemeral') }} select * from {{ ref('customers') }}",
            "customer_count.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ ref('eph') }}",
        }

    def test_deferred_behind_ephemeral(self, project):
        run_dbt(["run", "-s", "customers", "--vars", "{env: prod}"])
        state = os.path.join(project.project_root, "prod_state")
        os.makedirs(state)
        shutil.copy(os.path.join(project.project_root, "target", "manifest.json"), state)
        # A stale dev copy exists, but --favor-state reads prod
        run_dbt(["run", "-s", "customers"])

        _, log = run_dbt_and_capture(
            ["run", "-s", "customer_count", "--defer", "--favor-state", "--state", state],
            expect_pass=False,
        )
        assert "deferred" in log
        assert rows(
            project,
            "select count(*) from duckdb_triggers() where table_name like 'customers_%'",
        ) == [(0,)]


@requires_triggers
class TestMaterializedViewsShareUpstreamInParallel:
    """Several views on one upstream, first built in parallel."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": sources_yml,
            **{
                f"totals_{i}.sql": f"{{{{ config(materialized='materialized_view') }}}} select sum(amount) + {i} as total from {{{{ source('raw', 'orders') }}}}"
                for i in range(4)
            },
        }

    def test_parallel_first_build(self, project):
        create_sources(project)
        run_dbt(["run", "--threads", "4"])
        project.run_sql(f"insert into {project.test_schema}.orders values (9, 1, 100)")
        for i in range(4):
            assert rows(project, f"select total from {project.test_schema}.totals_{i}") == [
                (142 + i,)
            ]


@requires_triggers
class TestMaterializedViewSeedLoadWithoutTransactions:
    """With disable_transactions, an ordinary seed load whose refresh fails keeps its rows."""

    @pytest.fixture(scope="class")
    def profiles_config_update(self, dbt_profile_target, unique_schema):
        target = {**dbt_profile_target, "schema": unique_schema, "disable_transactions": True}
        return {"test": {"outputs": {"dev": target}, "target": "dev"}}

    @pytest.fixture(scope="class")
    @classmethod
    def seeds(cls):
        return {"regions.csv": "code\nnorth\nsouth\n"}

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "checked.sql": "{{ config(materialized='materialized_view') }} select case when code = 'bad' then error('bad region') else code end as code from {{ ref('regions') }}",
        }

    def test_failed_load_keeps_rows(self, project):
        s = project.test_schema
        run_dbt(["seed"])
        run_dbt(["run"])
        write_file("code\nnorth\nbad\n", project.project_root, "seeds", "regions.csv")
        run_dbt(["seed"], expect_pass=False)
        assert rows(project, f"select code from {s}.regions") == [("north",), ("south",)]
        assert rows(project, f"select code from {s}.checked") == [("north",), ("south",)]


@requires_triggers
class TestMaterializedViewExternalSourceRejected:
    """A source with an external location is refused, even if a table with its name exists."""

    @pytest.fixture(scope="class")
    @classmethod
    def models(cls):
        return {
            "sources.yml": """
version: 2
sources:
  - name: files
    schema: "{{ target.schema }}"
    meta:
      external_location: "{{ env_var('MV_TEST_PARQUET') }}"
    tables:
      - name: events
""",
            "event_count.sql": "{{ config(materialized='materialized_view') }} select count(*) as n from {{ source('files', 'events') }}",
        }

    def test_external_source(self, project, monkeypatch):
        s = project.test_schema
        path = os.path.join(project.project_root, "events.parquet")
        project.run_sql(f"copy (select 1 as id) to '{path}' (format parquet)")
        monkeypatch.setenv("MV_TEST_PARQUET", path)
        project.run_sql(f"create table {s}.events (id int)")
        _, log = run_dbt_and_capture(["run"], expect_pass=False)
        assert "reads an external location" in log
        assert rows(
            project, "select count(*) from duckdb_triggers() where table_name = 'events'"
        ) == [(0,)]


# dbt-tests-adapter's suites, run against this materialization


def query_relation_type(project, relation):
    """The type dbt lists the relation as."""
    schema_relation = project.adapter.Relation.create(
        database=relation.database, schema=relation.schema
    )
    with get_connection(project.adapter):
        listed = project.adapter.list_relations_without_caching(schema_relation)
    for r in listed:
        if r.identifier.lower() == relation.identifier.lower():
            return str(r.type)
    return None


@requires_triggers
class TestMaterializedViewBasic(MaterializedViewBasic):
    @staticmethod
    def insert_record(project, table, record):
        project.run_sql(f"insert into {table} values {record}")

    @staticmethod
    def refresh_materialized_view(project, materialized_view):
        run_dbt(["run", "--models", materialized_view.identifier])

    @staticmethod
    def query_row_count(project, relation):
        return project.run_sql(f"select count(*) from {relation}", fetch="one")[0]

    @staticmethod
    def query_relation_type(project, relation):
        return query_relation_type(project, relation)

    def test_materialized_view_only_updates_after_refresh(
        self, project, my_materialized_view, my_seed
    ):
        # The opposite of the base test: the triggers refresh the view on every write
        view_start = self.query_row_count(project, my_materialized_view)
        self.insert_record(project, my_seed, (4, 400))
        assert self.query_row_count(project, my_materialized_view) == view_start + 1


class DuckDBMaterializedViewChanges(MaterializedViewChanges):
    """Alter: refresh_strategy (swaps the triggers). Replace: the model SQL."""

    @staticmethod
    def check_start_state(project, materialized_view):
        assert_triggers_are(project, materialized_view.identifier, 1, DEFAULT_STRATEGY)
        assert rows(project, f"select sum(value) from {materialized_view}") == [(600,)]

    @staticmethod
    def change_config_via_alter(project, materialized_view):
        model = get_model_file(project, materialized_view)
        set_model_file(
            project,
            materialized_view,
            model.replace(
                "materialized='materialized_view',",
                "materialized='materialized_view', refresh_strategy='merge',",
            ),
        )

    @staticmethod
    def check_state_alter_change_is_applied(project, materialized_view):
        assert_triggers_are(project, materialized_view.identifier, 1, "merge")

    @staticmethod
    def change_config_via_replace(project, materialized_view):
        model = get_model_file(project, materialized_view)
        set_model_file(
            project,
            materialized_view,
            model.replace("select *", "select id, value * 2 as value"),
        )

    @staticmethod
    def check_state_replace_change_is_applied(project, materialized_view):
        assert rows(project, f"select sum(value) from {materialized_view}") == [(1200,)]

    @staticmethod
    def query_relation_type(project, relation):
        return query_relation_type(project, relation)


@requires_triggers
class TestMaterializedViewChangesApply(
    DuckDBMaterializedViewChanges, MaterializedViewChangesApplyMixin
):
    pass


@requires_triggers
class TestMaterializedViewChangesContinue(
    DuckDBMaterializedViewChanges, MaterializedViewChangesContinueMixin
):
    pass


@requires_triggers
class TestMaterializedViewChangesFail(
    DuckDBMaterializedViewChanges, MaterializedViewChangesFailMixin
):
    pass


@requires_triggers
class TestMaterializedViewCatalogRelationTypes(CatalogRelationTypes):
    pass
