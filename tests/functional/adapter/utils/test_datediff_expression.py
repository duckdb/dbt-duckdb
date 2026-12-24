import pytest

from dbt.tests.util import run_dbt

# datediff casts its arguments, so an expression has to be cast as a whole.
datediff_expression_model = """
with dates as (
    select
        date '2024-01-01' as ordered_on,
        date '2024-01-05' as shipped_on,
        timestamptz '2024-01-05 12:00:00+00' as delivered_at
)

select
    {{ dbt.datediff("ordered_on + interval 1 day", "shipped_on", "day") }} as first_date_days,
    {{ dbt.datediff("ordered_on", "shipped_on - interval 1 day", "day") }} as second_date_days,
    {{ dbt.datediff("shipped_on", "delivered_at at time zone 'UTC'", "hour") }} as time_zone_hours
from dates
"""


class TestDateDiffExpression:
    @pytest.fixture(scope="class")
    def models(self):
        return {"datediff_expression.sql": datediff_expression_model}

    def test_expressions_are_cast_as_a_whole(self, project):
        run_dbt(["run"])
        row = project.run_sql("select * from {schema}.datediff_expression", fetch="one")
        assert tuple(row) == (3, 3, 12)


# 2024-01-06 is a Saturday, so the next day starts a week. DuckDB's own date_diff has weeks
# that start on Monday, so it must not be used for any spelling of the date part.
datediff_week_case_model = """
select
    {{ dbt.datediff("'2024-01-06'", "'2024-01-07'", "week") }} as lower_case,
    {{ dbt.datediff("'2024-01-06'", "'2024-01-07'", "WEEK") }} as upper_case
"""


class TestDateDiffWeekCase:
    @pytest.fixture(scope="class")
    def models(self):
        return {"datediff_week_case.sql": datediff_week_case_model}

    def test_date_part_is_case_insensitive(self, project):
        run_dbt(["run"])
        row = project.run_sql("select * from {schema}.datediff_week_case", fetch="one")
        assert tuple(row) == (1, 1)
