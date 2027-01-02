import datetime
import math
from decimal import Decimal

import pytest

from dbt.tests.adapter.simple_seed.test_seed import SeedTestBase
from dbt.tests.adapter.simple_seed.test_seed import SeedUniqueDelimiterTestBase
from dbt.tests.util import run_dbt

seeds__null_literals_csv = """id,amount,name,signup_date
1,10,alice,2024-01-01
2,null,null,null
3,NULL,NULL,NULL
4,Null,Null,Null
5,,,
6,"null","null","null"
""".lstrip()

seeds__null_literals_yml = """
seeds:
  - name: agate_nulls
    config:
      fast: false
"""

seeds__single_quotes_csv = """id,name
1,'alice'
2,'bob'
""".lstrip()

# First quoted cell appears after DuckDB's 20,480-row CSV sniffer sample window (#1060)
seeds__late_quote_csv = (
    "id,name\n" + "".join(f"{i},name {i}\n" for i in range(1, 25001)) + '25001,"doe, jane"\n'
)

seeds__single_quotes_yml = """
seeds:
  - name: agate_single_quotes
    config:
      fast: false
"""

# Mixed CRLF for >20,480 rows followed by LF at the end
seeds__mixed_newlines_csv = (
    "id,name\r\n" + "".join(f"{i},name {i}\r\n" for i in range(1, 21000)) + "21000,last\n"
)

seeds__null_edge_cases_csv = (
    "id,val,txt\n1,nUlL,nUlL\n2, null , null \n3,   ,   \n4,10,  padded  \n"
)

seeds__number_formatting_csv = (
    "id,thousands,currency,pct,sci,extreme,special\n"
    '1,"1,000",$100,50%,1e5,1000000000000000000000000,1.5\n'
    '2,"2,500.75",$9.99,12.5%,2e5,0.000000000000000000000001,NaN\n'
    '3,"0",$0,0%,0,0,Infinity\n'
    "4,,,,,,-Infinity\n"
)

seeds__booleans_and_timestamps_csv = (
    "id,flag,compact_ts,tz_ts,d\n"
    "1, true ,20240105T123000,2024-01-05T12:30:00+05:00,2024-1-5\n"
    "2, false ,20240106T081500,2024-01-06T08:15:00Z,2024-01-06\n"
    "3,,,,\n"
)

seeds__csv_dialect_quirks_csv = (
    "id,a,b\r\n"
    '1, "alice","line1\r\nline2"\r\n'
    "# comment-like row without delimiter\r\n"
    "\r\n"
    "2,short_row\r\n"
    "3,'quoted',ok\r\n"
)

seeds__single_quote_delim_csv = "id'name\n1'alice\n2'bob\n"

seeds__column_overrides_csv = (
    "id,zip_code,arr,obj,js,dec,all_null\n"
    '1,00123,"[1, 2, 3]","{\'a\': 1}","{""k"": ""v""}",12.3400,\n'
    "2,,,,,,\n"
)

seeds__edge_cases_yml = """
seeds:
  - name: single_quote_delim
    config:
      delimiter: "'"
  - name: column_overrides
    config:
      column_types:
        zip_code: varchar
        arr: integer[]
        obj: struct(a integer)
        js: json
        dec: decimal(10, 4)
        all_null: date
"""


class TestSeedConfigFast(SeedTestBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"seeds": {"quote_columns": False, "fast": True}}

    def test_simple_seed_fast(self, project):
        self._build_relations_for_test(project)
        self._check_relation_end_state(run_result=run_dbt(["seed"]), project=project, exists=True)


class TestSeedWithUniqueDelimiter(SeedUniqueDelimiterTestBase):
    def test_seed_with_unique_delimiter(self, project):
        """Testing correct run of seeds with a unique delimiter (pipe in this case)"""
        self._build_relations_for_test(project)
        self._check_relation_end_state(run_result=run_dbt(["seed"]), project=project, exists=True)


class TestSeedWithWrongDelimiter(SeedUniqueDelimiterTestBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "seeds": {"quote_columns": False, "delimiter": ";"},
        }

    def test_seed_with_wrong_delimiter(self, project):
        """Testing failure of running dbt seed with a wrongly configured delimiter"""
        seed_result = run_dbt(["seed"], expect_pass=False)
        assert "syntax error" in seed_result.results[0].message.lower()


class TestSeedWithEmptyDelimiter(SeedUniqueDelimiterTestBase):
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {
            "seeds": {"quote_columns": False, "delimiter": ""},
        }

    def test_seed_with_empty_delimiter(self, project):
        """Testing failure of running dbt seed with an empty configured delimiter value"""
        seed_result = run_dbt(["seed"], expect_pass=False)
        assert "compilation error" in seed_result.results[0].message.lower()


class TestSeedNullLiterals:
    """dbt reads 'null' and empty cells in a seed file as NULL; legacy fast: false is accepted."""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "fast_nulls.csv": seeds__null_literals_csv,
            "agate_nulls.csv": seeds__null_literals_csv,
            "properties.yml": seeds__null_literals_yml,
        }

    def test_null_literals_load_as_null(self, project):
        results = run_dbt(["seed"])
        assert len(results) == 2

        for seed in ("fast_nulls", "agate_nulls"):
            rows = project.run_sql(
                f"""
                select id, amount, name, signup_date
                from {project.test_schema}.{seed}
                order by id
                """,
                fetch="all",
            )
            assert rows[0] == (1, 10, "alice", datetime.date(2024, 1, 1)), seed
            for row in rows[1:]:
                assert row[1:] == (None, None, None), (seed, row)


class TestSeedQuotes:
    """dbt only reads " as the quote of a seed file (#1060)."""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "fast_single_quotes.csv": seeds__single_quotes_csv,
            "agate_single_quotes.csv": seeds__single_quotes_csv,
            "late_quote.csv": seeds__late_quote_csv,
            "mixed_newlines.csv": seeds__mixed_newlines_csv,
            "properties.yml": seeds__single_quotes_yml,
        }

    def test_single_quotes_are_kept(self, project):
        run_dbt(["seed", "--select", "fast_single_quotes", "agate_single_quotes"])

        for seed in ("fast_single_quotes", "agate_single_quotes"):
            rows = project.run_sql(
                f"select id, name from {project.test_schema}.{seed} order by id", fetch="all"
            )
            assert rows == [(1, "'alice'"), (2, "'bob'")], seed

    def test_first_quoted_cell_after_the_sampled_rows(self, project):
        run_dbt(["seed", "--select", "late_quote"])

        rows = project.run_sql(
            f"select name from {project.test_schema}.late_quote where id = 25001", fetch="all"
        )
        assert rows == [("doe, jane",)]

    def test_mixed_crlf_and_lf_after_sampled_rows(self, project):
        run_dbt(["seed", "--select", "mixed_newlines"])

        rows = project.run_sql(
            f"select count(*), max(id) from {project.test_schema}.mixed_newlines", fetch="all"
        )
        assert rows == [(21000, 21000)]


class TestSeedAgateEdgeCases:
    """Verify the columnar seed loader preserves dbt/agate CSV parsing across edge cases."""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {
            "null_edge_cases.csv": seeds__null_edge_cases_csv,
            "number_formatting.csv": seeds__number_formatting_csv,
            "booleans_and_timestamps.csv": seeds__booleans_and_timestamps_csv,
            "csv_dialect_quirks.csv": seeds__csv_dialect_quirks_csv,
            "single_quote_delim.csv": seeds__single_quote_delim_csv,
            "column_overrides.csv": seeds__column_overrides_csv,
            "properties.yml": seeds__edge_cases_yml,
        }

    def test_agate_edge_cases(self, project):
        results = run_dbt(["seed"])
        assert len(results) == 6

        assert project.run_sql(
            f"select id, val, txt from {project.test_schema}.null_edge_cases order by id",
            fetch="all",
        ) == [
            (1, None, None),
            (2, None, None),
            (3, None, None),
            (4, 10, "  padded  "),
        ]

        num_rows = project.run_sql(
            f"select id, thousands, currency, pct, sci, extreme, special "
            f"from {project.test_schema}.number_formatting order by id",
            fetch="all",
        )
        assert num_rows[0] == (1, 1000.0, 100.0, 50.0, 100000, 1e24, 1.5)
        assert num_rows[1][:6] == (2, 2500.75, 9.99, 12.5, 200000, 1e-24)
        assert math.isnan(num_rows[1][6])
        assert num_rows[2] == (3, 0.0, 0.0, 0.0, 0, 0.0, float("inf"))
        assert num_rows[3] == (4, None, None, None, None, None, float("-inf"))

        assert project.run_sql(
            f"select id, flag, compact_ts, tz_ts, d "
            f"from {project.test_schema}.booleans_and_timestamps order by id",
            fetch="all",
        ) == [
            (
                1,
                True,
                datetime.datetime(2024, 1, 5, 12, 30),
                datetime.datetime(2024, 1, 5, 12, 30),
                datetime.date(2024, 1, 5),
            ),
            (
                2,
                False,
                datetime.datetime(2024, 1, 6, 8, 15),
                datetime.datetime(2024, 1, 6, 8, 15),
                datetime.date(2024, 1, 6),
            ),
            (3, None, None, None, None),
        ]

        assert project.run_sql(
            f"select id, a, b from {project.test_schema}.csv_dialect_quirks",
            fetch="all",
        ) == [
            ("1", ' "alice"', "line1\nline2"),
            ("# comment-like row without delimiter", None, None),
            (None, None, None),
            ("2", "short_row", None),
            ("3", "'quoted'", "ok"),
        ]

        assert project.run_sql(
            f"select id, name from {project.test_schema}.single_quote_delim order by id",
            fetch="all",
        ) == [(1, "alice"), (2, "bob")]

        assert project.run_sql(
            f"select * from {project.test_schema}.column_overrides order by id",
            fetch="all",
        ) == [
            (1, "00123", [1, 2, 3], {"a": 1}, '{"k": "v"}', Decimal("12.3400"), None),
            (2, None, None, None, None, None, None),
        ]


class TestSeedWithExternalAccessDisabled:
    """Seed loading must work when enable_external_access is disabled (e.g. SaaS mode)."""

    @pytest.fixture(scope="class")
    def dbt_profile_target(self):
        return {
            "type": "duckdb",
            "path": ":memory:",
            "config_options": {"enable_external_access": False},
        }

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"locked_seed.csv": seeds__single_quotes_csv}

    def test_fast_seed_without_external_access(self, project):
        results = run_dbt(["seed"])
        assert len(results) == 1
        rows = project.run_sql(
            f"select id, name from {project.test_schema}.locked_seed order by id", fetch="all"
        )
        assert rows == [(1, "'alice'"), (2, "'bob'")]


class TestSeedLargeIntegers:
    """Whole numbers outside the 4-byte INTEGER range load without column_types."""

    @pytest.fixture(scope="class")
    def seeds(self):
        return {"large_integers.csv": "id,phone,huge\n1,4155550100,9223372036854775808\n2,,-1\n"}

    def test_large_integers(self, project):
        results = run_dbt(["seed"])
        assert len(results) == 1
        relation = f"{project.test_schema}.large_integers"
        assert project.run_sql(
            f"select id, phone, huge from {relation} order by id", fetch="all"
        ) == [(1, 4155550100, 9223372036854775808), (2, None, -1)]
        assert project.run_sql(
            f"select typeof(id), typeof(phone), typeof(huge) from {relation} limit 1",
            fetch="one",
        ) == ("INTEGER", "BIGINT", "HUGEINT")
