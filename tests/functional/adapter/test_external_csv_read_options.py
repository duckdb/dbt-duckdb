import datetime

import duckdb
import pytest
from packaging.version import Version
from dbt.adapters.duckdb import DuckDBConnectionManager
from dbt.tests.util import relation_from_name, run_dbt

CSV_DATES = """
{{ config(materialized='external', format='csv',
          options={'DATE_FORMAT': "'%m/%d/%Y'", 'timestamp_format': "'%m/%d/%Y %H:%M:%S'"}) }}
select range::integer as id,
       (date '2024-01-01' + to_months(range::integer))::date as d,
       timestamp '2024-01-01 08:30:00' + to_months(range::integer) as ts
from range(0, 12)
"""

CSV_DELIMITER = """
{{ config(materialized='external', format='csv', delimiter='^') }}
select 1 as id, 'a' as label
"""

CSV_DIALECT = """
{{ config(materialized='external', format='csv',
          options={'SEP': "'^'", 'quote': '~', 'escape': '!'}) }}
select 1 as id, 'a^b~c' as label
"""

CSV_EXPLICIT_FORMAT = """
{{ config(materialized='external', format='csv',
          options={'dateformat': "'%m/%d/%Y'"},
          csv_read_options={'date_format': '%d/%m/%Y'}) }}
select date '2024-02-01' as d
"""


@pytest.mark.skipif(
    Version(duckdb.__version__) < Version("1.5.0"),
    reason="read_csv date_format named parameter requires DuckDB >= 1.5.0",
)
class TestExternalCsvReadOptions:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        dbt_profile_target["external_root"] = str(tmp_path_factory.mktemp("csv_read_options"))
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "csv_dates.sql": CSV_DATES,
            "csv_delimiter.sql": CSV_DELIMITER,
            "csv_dialect.sql": CSV_DIALECT,
            "explicit_format.sql": CSV_EXPLICIT_FORMAT,
            "downstream_dates.sql": "select * from {{ ref('csv_dates') }}",
            "downstream_dialect.sql": "select * from {{ ref('csv_dialect') }}",
        }

    def test_read_back(self, project):
        run_dbt()
        dates = relation_from_name(project.adapter, "csv_dates")
        delimiter = relation_from_name(project.adapter, "csv_delimiter")
        dialect = relation_from_name(project.adapter, "csv_dialect")
        explicit = relation_from_name(project.adapter, "explicit_format")

        assert project.run_sql(f"select d, ts from {dates} where id=1", fetch="one") == (
            datetime.date(2024, 2, 1),
            datetime.datetime(2024, 2, 1, 8, 30),
        )
        assert project.run_sql(f"select id, label from {delimiter}", fetch="one") == (1, "a")
        assert project.run_sql(f"select id, label from {dialect}", fetch="one") == (1, "a^b~c")
        assert project.run_sql(f"select d from {explicit}", fetch="one") == (
            datetime.date(2024, 1, 2),
        )

        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", "downstream_dates", "downstream_dialect"])
        downstream = relation_from_name(project.adapter, "downstream_dates")
        assert project.run_sql(f"select d, ts from {downstream} where id=1", fetch="one") == (
            datetime.date(2024, 2, 1),
            datetime.datetime(2024, 2, 1, 8, 30),
        )
        downstream_dialect = relation_from_name(project.adapter, "downstream_dialect")
        assert project.run_sql(f"select id, label from {downstream_dialect}", fetch="one") == (
            1,
            "a^b~c",
        )
