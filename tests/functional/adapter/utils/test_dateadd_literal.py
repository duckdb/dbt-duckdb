from datetime import datetime, timezone

import pytest

from dbt.tests.util import run_dbt

# dateadd must accept a bare quoted date or timestamp, as the dbt documentation example does.
dateadd_literal_model = """
select
    {{ dbt.dateadd('month', 1, "'2021-08-12'") }} as plus_month,
    {{ dbt.dateadd('day', 3, "'2021-08-12 10:30:00'") }} as plus_days,
    {{ dbt.dateadd('quarter', 1, "'2021-08-12'") }} as plus_quarter,
    {{ dbt.dateadd('week', 2, "'2021-08-12'") }} as plus_weeks,
    {{ dbt.dateadd('month', 1, "cast('2021-08-12' as date)") }} as plus_month_date,
    {{ dbt.dateadd('hour', 5, "'2021-08-12 10:30:00+00'::timestamptz") }} as plus_hours_tz
"""


class TestDateAddStringLiteral:
    @pytest.fixture(scope="class")
    def models(self):
        return {"dateadd_literal.sql": dateadd_literal_model}

    def test_string_literal_is_accepted(self, project):
        run_dbt(["run"])
        row = project.run_sql("select * from {schema}.dateadd_literal", fetch="one")
        assert [str(v) for v in row[:5]] == [
            "2021-09-12 00:00:00",
            "2021-08-15 10:30:00",
            "2021-11-12 00:00:00",
            "2021-08-26 00:00:00",
            "2021-09-12 00:00:00",
        ]
        # A timestamp with a time zone keeps its zone: the macro must not cast it away.
        assert row[5].tzinfo is not None
        assert row[5].astimezone(timezone.utc) == datetime(
            2021, 8, 12, 15, 30, tzinfo=timezone.utc
        )
