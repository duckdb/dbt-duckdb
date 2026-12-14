import datetime

import pytest
from dbt.adapters.duckdb import DuckDBConnectionManager
from dbt.tests.util import relation_from_name, run_dbt

JSON_DATES = """
{{ config(materialized='external', format='json',
          options={'DATE_FORMAT': "'%m/%d/%Y'", 'timestamp_format': "'%m/%d/%Y %H:%M:%S'"}) }}
select range::integer as id,
       (date '2024-01-01' + to_months(range::integer))::date as d,
       timestamp '2024-01-01 08:30:00' + to_months(range::integer) as ts
from range(0, 12)
"""

JSON_AMBIGUOUS_DATES = """
{{ config(materialized='external', format='json', options={'dateformat': "'%m-%d-%Y'"}) }}
select range::integer as id,
       (date '2024-01-01' + to_months(range::integer))::date as d
from range(0, 12)
"""

JSON_EXPLICIT_FORMAT = """
{{ config(materialized='external', format='json',
          options={'dateformat': "'%m-%d-%Y'"},
          json_read_options={'date_format': '%d-%m-%Y'}) }}
select date '2024-02-01' as d
"""


class TestExternalJsonReadOptions:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        dbt_profile_target["external_root"] = str(tmp_path_factory.mktemp("json_read_options"))
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "json_dates.sql": JSON_DATES,
            "json_ambiguous_dates.sql": JSON_AMBIGUOUS_DATES,
            "explicit_format.sql": JSON_EXPLICIT_FORMAT,
            "downstream_dates.sql": "select * from {{ ref('json_dates') }}",
        }

    def test_read_back(self, project):
        run_dbt()
        dates = relation_from_name(project.adapter, "json_dates")
        ambiguous = relation_from_name(project.adapter, "json_ambiguous_dates")
        explicit = relation_from_name(project.adapter, "explicit_format")

        february = (datetime.date(2024, 2, 1), datetime.datetime(2024, 2, 1, 8, 30))
        assert project.run_sql(f"select d, ts from {dates} where id=1", fetch="one") == february
        assert project.run_sql(f"select d from {ambiguous} where id=1", fetch="one") == (
            datetime.date(2024, 2, 1),
        )
        assert project.run_sql(f"select d from {explicit}", fetch="one") == (
            datetime.date(2024, 1, 2),
        )

        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", "downstream_dates"])
        downstream = relation_from_name(project.adapter, "downstream_dates")
        assert (
            project.run_sql(f"select d, ts from {downstream} where id=1", fetch="one") == february
        )
