import datetime
from decimal import Decimal
import math

import pytest

from dbt.tests.adapter.simple_seed.test_seed import SeedTestBase
from dbt.tests.adapter.simple_seed.test_seed import SeedUniqueDelimiterTestBase
from dbt.tests.util import (
    check_relations_equal,
    run_dbt,
)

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

seeds__parity_yml = """
seeds:
  - name: fast_single_quote_delim
    config:
      delimiter: "'"
  - name: slow_single_quote_delim
    config:
      delimiter: "'"
      fast: false
  - name: fast_column_overrides
    config:
      column_types:
        zip_code: varchar
        arr: integer[]
        obj: struct(a integer)
        js: json
        dec: decimal(10, 4)
        all_null: date
  - name: slow_column_overrides
    config:
      fast: false
      column_types:
        zip_code: varchar
        arr: integer[]
        obj: struct(a integer)
        js: json
        dec: decimal(10, 4)
        all_null: date
  - name: slow_null_edge_cases
    config:
      fast: false
  - name: slow_number_formatting
    config:
      fast: false
  - name: slow_booleans_and_timestamps
    config:
      fast: false
  - name: slow_csv_dialect_quirks
    config:
      fast: false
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
    """dbt reads 'null' and empty cells in a seed file as NULL; the fast path must agree."""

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
    """dbt only reads " as the quote of a seed file; the fast path must match (#1060)."""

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


class TestSeedFastSlowParity:
    """Verify the default fast seed loader matches fast: false across agate/CSV edge cases."""

    PARITY_CASES = (
        "null_edge_cases",
        "number_formatting",
        "booleans_and_timestamps",
        "csv_dialect_quirks",
        "single_quote_delim",
        "column_overrides",
    )

    @pytest.fixture(scope="class")
    def seeds(self):
        csvs = {
            "null_edge_cases": seeds__null_edge_cases_csv,
            "number_formatting": seeds__number_formatting_csv,
            "booleans_and_timestamps": seeds__booleans_and_timestamps_csv,
            "csv_dialect_quirks": seeds__csv_dialect_quirks_csv,
            "single_quote_delim": seeds__single_quote_delim_csv,
            "column_overrides": seeds__column_overrides_csv,
        }
        files = {"properties.yml": seeds__parity_yml}
        for name, content in csvs.items():
            files[f"fast_{name}.csv"] = content
            files[f"slow_{name}.csv"] = content
        return files

    def test_fast_matches_slow_across_all_cases(self, project):
        results = run_dbt(["seed"])
        assert len(results) == len(self.PARITY_CASES) * 2

        for name in self.PARITY_CASES:
            fast_name = f"fast_{name}"
            slow_name = f"slow_{name}"
            if name != "column_overrides":
                check_relations_equal(project.adapter, [fast_name, slow_name])
            else:
                # JSON/STRUCT/LIST columns compare cleanly via Python fetchall
                fast_rows = project.run_sql(
                    f"select * from {project.test_schema}.{fast_name} order by id", fetch="all"
                )
                slow_rows = project.run_sql(
                    f"select * from {project.test_schema}.{slow_name} order by id", fetch="all"
                )
                assert fast_rows == slow_rows
                assert fast_rows[0] == (
                    1,
                    "00123",
                    [1, 2, 3],
                    {"a": 1},
                    '{"k": "v"}',
                    Decimal("12.3400"),
                    None,
                )

        # Spot-check extreme Decimal scales & NaN/Inf didn't silently truncate
        num_rows = project.run_sql(
            f"select id, thousands, currency, pct, sci, extreme, special "
            f"from {project.test_schema}.fast_number_formatting order by id",
            fetch="all",
        )
        assert num_rows[0] == (1, 1000.0, 100.0, 50.0, 100000, 1e24, 1.5)
        assert num_rows[1][:6] == (2, 2500.75, 9.99, 12.5, 200000, 1e-24)
        assert math.isnan(num_rows[1][6])
        assert num_rows[2][6] == float("inf")
        assert num_rows[3][6] == float("-inf")


class TestSeedWithExternalAccessDisabled:
    """Fast seed loading must work when enable_external_access is disabled (e.g. SaaS mode)."""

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
