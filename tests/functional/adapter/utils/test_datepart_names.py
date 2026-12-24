import pytest

from dbt.tests.util import run_dbt

# 2024-01-06 is a Saturday, so the next day starts a week. DuckDB's own date_diff has weeks
# that start on Monday, so it must not be used for any name of the week date part.
datediff_model = """
{% for part in ["week", "WEEK", " week ", "weeks", "w", "weekofyear", "yearweek", " DAYS "] %}
select
    {{ loop.index }} as id,
    {{ dbt.datediff("'2024-01-06'", "'2024-01-07'", part) }} as difference
{% if not loop.last %}union all{% endif %}
{% endfor %}
"""

last_day_model = """
{% for part in ["quarter", "QUARTER", " quarter ", "quarters", " MONTH "] %}
select
    {{ loop.index }} as id,
    {{ dbt.last_day("cast('2024-02-10' as date)", part) }} as last_day
{% if not loop.last %}union all{% endif %}
{% endfor %}
"""

dateadd_model = """
{% for part in ["quarter", " QUARTER ", "quarters", "week", " WEEK ", "weeks", " Day "] %}
select
    {{ loop.index }} as id,
    cast({{ dbt.dateadd(part, 1, "'2024-01-01'") }} as date) as added
{% if not loop.last %}union all{% endif %}
{% endfor %}
"""


class TestDatepartNames:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "names_datediff.sql": datediff_model,
            "names_last_day.sql": last_day_model,
            "names_dateadd.sql": dateadd_model,
        }

    @pytest.fixture(scope="class", autouse=True)
    def run_models(self, project):
        run_dbt(["run"])

    def values(self, project, model, column):
        sql = f"select {column}::varchar from {{schema}}.{model} order by id"
        return [row[0] for row in project.run_sql(sql, fetch="all")]

    def test_datediff(self, project):
        assert self.values(project, "names_datediff", "difference") == ["1"] * 8

    def test_last_day(self, project):
        expected = ["2024-03-31"] * 4 + ["2024-02-29"]
        assert self.values(project, "names_last_day", "last_day") == expected

    def test_dateadd(self, project):
        expected = ["2024-04-01"] * 3 + ["2024-01-08"] * 3 + ["2024-01-02"]
        assert self.values(project, "names_dateadd", "added") == expected
