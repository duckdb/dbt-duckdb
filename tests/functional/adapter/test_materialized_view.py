"""Functional tests for the trigger-maintained materialized_view materialization.

Triggers arrived in DuckDB 2.0. MotherDuck doesn't support them yet, and the Buena Vista
profile pins DuckDB 1.5, so those profiles are skipped.
"""

import os
import tempfile

import duckdb
import pytest
from packaging.version import Version

from dbt.tests.util import run_dbt, run_dbt_and_capture, write_file

HAS_TRIGGERS = Version(duckdb.__version__) >= Version("2.0.0.dev0")
requires_triggers = pytest.mark.skipif(
    not HAS_TRIGGERS, reason="materialized_view needs DuckDB >= 2.0 (CREATE TRIGGER)"
)

pytestmark = [
    pytest.mark.skip_profile("buenavista", "md"),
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

# A dimension model built by the table materialization, so we can rebuild it under the MV.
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
select *, 1 as extra from (values (1, 'north'), (2, 'south'), (3, 'east')) as t(customer_id, region_code)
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
    project.run_sql(
        f"insert into {s}.orders values (1, 1, 10), (2, 1, 20), (3, 2, 5), (4, 3, 7)"
    )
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


def mv_triggers(project, mv_name):
    return rows(
        project,
        f"""
        select table_name, trigger_name from duckdb_triggers()
        where schema_name = '{project.test_schema}'
          and trigger_name like 'dbt_mv%{mv_name}%'
        """,
    )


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
        # Three statement triggers on each of the two upstream tables
        triggers = mv_triggers(project, "order_totals")
        assert {t for t, _ in triggers} == {"orders", "customers"}
        assert sorted({n for _, n in triggers}) == [
            f"dbt_mv__{s}__order_totals__delete",
            f"dbt_mv__{s}__order_totals__insert",
            f"dbt_mv__{s}__order_totals__update",
        ]

        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A write to the other upstream refreshes the view too
        project.run_sql(f"update {s}.customers set region_code = 'west' where customer_id = 1")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # A write that fails rolls the view back with it
        with pytest.raises(Exception):
            project.run_sql(f"insert into {s}.orders values (9, 1, 'not a number')")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)


@requires_triggers
class TestMaterializedViewRebuild(BaseMaterializedView):
    def test_rebuild_mv(self, project):
        before = mv_triggers(project, "order_totals")
        assert len(before) == 6

        run_dbt(["run", "-s", "order_totals"])
        assert mv_triggers(project, "order_totals") == before
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # Switching the model to a table drops the triggers that maintained it
        write_file(
            order_totals_full_sql.replace("materialized_view", "table"),
            project.project_root, "models", "order_totals.sql",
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
        assert rows(project, f"select region_code from {s}.customers where customer_id = 2") == [("north",)]
        assert len(mv_triggers(project, "order_totals")) == 6
        assert_mv_current(project, "order_totals", ORDER_TOTALS_FULL_QUERY)
        exercise_dml(project, "order_totals", ORDER_TOTALS_FULL_QUERY)

        # Changed columns: dbt swaps the table, detaches the view and warns
        write_file(customers_new_column_sql, project.project_root, "models", "customers.sql")
        _, log = run_dbt_and_capture(["run", "-s", "customers"])
        assert "can no longer be refreshed by trigger" in log
        assert "order_totals" in log
        assert mv_triggers(project, "order_totals") == []
        assert rows(project, f"select extra from {s}.customers limit 1") == [(1,)]

        # Rebuilding the view re-attaches it
        run_dbt(["run", "-s", "order_totals"])
        assert len(mv_triggers(project, "order_totals")) == 6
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
            where schema_name = '{s}' and trigger_name like 'dbt_mv%order_totals%'
            """,
        )
        assert len(triggers) == 9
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
        project.run_sql(f"update {s}.regions set region_name = 'Norte' where region_code = 'north'")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
        project.run_sql(f"update {s}.customers set region_code = 'south' where customer_id = 1")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)
        project.run_sql(f"delete from {s}.customers where customer_id = 2")
        assert_mv_current(project, "order_totals", ORDER_TOTALS_KEYED_QUERY)

        # Rebuilding the keyed view keeps it working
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
@pytest.mark.skip_profile("buenavista", "md")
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

        # A re-seed truncates and reloads the table, which fires the triggers
        write_file("item,price\na,1\nb,2\nc,10\n", project.project_root, "seeds", "prices.csv")
        run_dbt(["seed"])
        assert rows(project, f"select total from {s}.price_total") == [(13,)]



@requires_triggers
class TestMaterializedViewForeignKeyUpstream:
    """A table with a foreign key is rebuilt by dropping and recreating it, not by a rename
    swap, which would silently drop the triggers. dbt detaches the view and warns instead."""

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

    def test_rebuild_detaches_with_warning(self, project):
        run_dbt(["run"])
        s = project.test_schema
        assert len(mv_triggers(project, "child_total")) == 3
        project.run_sql(f"insert into {s}.child values (1, 10)")
        assert rows(project, f"select total from {s}.child_total") == [(15,)]

        _, log = run_dbt_and_capture(["run", "-s", "child"])
        assert "is rebuilt by dropping and recreating it" in log
        assert "child_total" in log
        assert mv_triggers(project, "child_total") == []

        # Rebuilding the view re-attaches it
        run_dbt(["run", "-s", "child_total"])
        assert len(mv_triggers(project, "child_total")) == 3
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
