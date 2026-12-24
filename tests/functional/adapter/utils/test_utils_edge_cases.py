from datetime import date

import pytest
from dbt.tests.util import run_dbt

listagg_nulls_model = """
with src as (
    select 1 as grp, null::varchar as val, 1 as ord
    union all select 1, 'a', 2
    union all select 1, null, 3
    union all select 1, 'b', 4
    union all select 1, 'c', 5
)
select
    {{ dbt.listagg('val', "', '", 'order by ord', 2) }} as limited,
    {{ dbt.listagg('val', "', '", 'order by ord') }} as unlimited
from src
group by grp
"""

listagg_distinct_model = """
with src as (
    select 1 as grp, null::varchar as val
    union all select 1, 'c'
    union all select 1, 'a'
    union all select 1, 'a'
    union all select 1, null
    union all select 1, 'b'
    union all select 1, 'b'
)
select
    {{ dbt.listagg('DISTINCT val', "', '", 'order by val nulls first', 2) }} as distinct_nulls_first_limited,
    {{ dbt.listagg('DISTINCT val', "', '", 'order by val', 2) }} as distinct_limited,
    {{ dbt.listagg('DISTINCT val', "', '", 'order by val nulls first') }} as distinct_unlimited
from src
group by grp
"""

listagg_all_nulls_model = """
with src as (
    select 1 as grp, null::varchar as val, 1 as ord
    union all select 1, null::varchar, 2
)
select
    {{ dbt.listagg('val', "', '", 'order by ord', 2) }} as limited,
    {{ dbt.listagg('DISTINCT val', "', '", 'order by val nulls first', 2) }} as distinct_limited,
    {{ dbt.listagg('val', "', '", 'order by ord') }} as unlimited
from src
group by grp
"""

last_day_literal_model = """
select
    {{ dbt.last_day("'2021-08-12'", 'quarter') }} as q_end,
    {{ dbt.last_day("'2021-08-12'", 'month') }} as m_end
"""

dateadd_expr_model = """
select
    {{ dbt.dateadd('day', 1, "coalesce(null, date '2021-08-12')") }} as from_coalesce,
    {{ dbt.dateadd('day', 2, "case when true then date '2021-08-12' end") }} as from_case
"""

delete_insert_str_predicate_model = """
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='id',
    incremental_predicates="id > 1"
) }}
{% if is_incremental() %}
select 1 as id, 'updated_blocked' as val
union all
select 2 as id, 'updated_allowed' as val
{% else %}
select 1 as id, 'orig_1' as val
union all
select 2 as id, 'orig_2' as val
{% endif %}
"""


class TestUtilsMacroAndDeleteInsertEdgeCases:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "listagg_nulls.sql": listagg_nulls_model,
            "listagg_distinct.sql": listagg_distinct_model,
            "listagg_all_nulls.sql": listagg_all_nulls_model,
            "last_day_literal.sql": last_day_literal_model,
            "dateadd_expr.sql": dateadd_expr_model,
            "delete_insert_str_predicate.sql": delete_insert_str_predicate_model,
        }

    def test_utils_and_delete_insert_edge_cases(self, project):
        run_dbt(["run"])

        # listagg with limit_num must skip NULLs rather than counting them toward the limit
        limited, unlimited = project.run_sql(
            "select limited, unlimited from {schema}.listagg_nulls", fetch="one"
        )
        assert limited == "a, b"
        assert unlimited == "a, b, c"

        # listagg with DISTINCT and limit_num must deduplicate, order, and skip NULLs first
        distinct_nulls_first_limited, distinct_limited, distinct_unlimited = project.run_sql(
            "select distinct_nulls_first_limited, distinct_limited, distinct_unlimited "
            "from {schema}.listagg_distinct",
            fetch="one",
        )
        assert distinct_nulls_first_limited == "a, b"
        assert distinct_limited == "a, b"
        assert distinct_unlimited == "a, b, c"

        # listagg over all-NULL inputs returns NULL with or without DISTINCT and limit_num
        all_null_limited, all_null_distinct_limited, all_null_unlimited = project.run_sql(
            "select limited, distinct_limited, unlimited from {schema}.listagg_all_nulls",
            fetch="one",
        )
        assert all_null_limited is None
        assert all_null_distinct_limited is None
        assert all_null_unlimited is None

        # last_day accepts bare string literals for quarter and month
        q_end, m_end = project.run_sql(
            "select q_end, m_end from {schema}.last_day_literal", fetch="one"
        )
        assert q_end == date(2021, 9, 30)
        assert m_end == date(2021, 8, 31)

        # dateadd parenthesizes arbitrary expressions safely
        from_coalesce, from_case = project.run_sql(
            "select from_coalesce, from_case from {schema}.dateadd_expr", fetch="one"
        )
        assert str(from_coalesce) == "2021-08-13 00:00:00"
        assert str(from_case) == "2021-08-14 00:00:00"

        # Second run exercises delete+insert with a single-string incremental_predicates
        run_dbt(["run", "--select", "delete_insert_str_predicate"])
        rows = sorted(
            project.run_sql(
                "select id, val from {schema}.delete_insert_str_predicate", fetch="all"
            )
        )
        # id=1 was protected from delete by incremental_predicates="id > 1",
        # so both orig_1 and updated_blocked exist; id=2 was replaced cleanly.
        assert rows == [
            (1, "orig_1"),
            (1, "updated_blocked"),
            (2, "updated_allowed"),
        ]
