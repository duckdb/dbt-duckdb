import os

import duckdb
import pytest
from packaging.version import Version
from dbt.tests.util import relation_from_name, run_dbt

# The partition columns of an external model are read back from the hive paths,
# where DuckDB can only guess their types from the path text
model_sql = """
select id, amount::decimal(10,2) as amount, flag, bucket::smallint as bucket
from (values (1, 1.50, true, 7), (2, 2.25, false, 8), (3, null, null, null)) t(id, amount, flag, bucket)
"""


def partitioned(format, partition_by, extra=""):
    return (
        '{{ config(materialized="external", format="%s", options={"partition_by": "%s"}%s) }}'
        % (format, partition_by, extra)
    ) + model_sql


# the model returned no rows, so only the sentinel row of NULLs is written
parquet_empty_sql = (
    '{{ config(materialized="external", format="parquet", options={"partition_by": "amount"}) }}'
    + "\nselect 1 as id, 1.50::decimal(10,2) as amount where false"
)

# hive_types in the read options are kept
read_options = (
    ', parquet_read_options={"union_by_name": false, "hive_types": {"amount": "VARCHAR"}}'
)

# hive_partitioning turned on in the read options still gets the types
hive_partitioning_options = (
    ', parquet_read_options={"union_by_name": false, "hive_partitioning": true}'
)

EXPECTED = [(1, "1.50", True, 7), (2, "2.25", False, 8), (3, None, None, None)]


class TestExternalPartitionTypes:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "partition_types")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def models(self):
        models = {
            "parquet_amount.sql": partitioned("parquet", "amount"),
            "parquet_flag_bucket.sql": partitioned("parquet", "flag, bucket"),
            "csv_amount.sql": partitioned("csv", "amount"),
            "parquet_empty.sql": parquet_empty_sql,
            "parquet_read_options.sql": partitioned("parquet", "amount", read_options),
            "parquet_hive_partitioning.sql": partitioned(
                "parquet", "amount", hive_partitioning_options
            ),
        }
        if Version(duckdb.__version__) >= Version("1.5.0"):
            models["json_flag_bucket.sql"] = partitioned("json", "flag, bucket")
        return models

    def test_partition_types(self, project):
        results = run_dbt()
        has_json_partition = Version(duckdb.__version__) >= Version("1.5.0")
        assert len(results) == (7 if has_json_partition else 6)

        partition_types = {
            "parquet_amount": {"amount": "DECIMAL(10,2)"},
            "parquet_flag_bucket": {"flag": "BOOLEAN", "bucket": "SMALLINT"},
            "csv_amount": {"amount": "DECIMAL(10,2)"},
            "parquet_hive_partitioning": {"amount": "DECIMAL(10,2)"},
        }
        if has_json_partition:
            partition_types["json_flag_bucket"] = {"flag": "BOOLEAN", "bucket": "SMALLINT"}
        for name, expected_types in partition_types.items():
            relation = relation_from_name(project.adapter, name)
            for column, expected_type in expected_types.items():
                column_type = project.run_sql(
                    f"select typeof({column}) from {relation} limit 1", fetch="one"
                )
                assert column_type[0] == expected_type, (name, column)
            result = project.run_sql(
                f"select id, amount::decimal(10,2)::varchar, flag, bucket from {relation} order by id",
                fetch="all",
            )
            assert [tuple(row) for row in result] == EXPECTED, name

        # a typed partition column can be aggregated without a cast
        relation = relation_from_name(project.adapter, "parquet_amount")
        result = project.run_sql(f"select sum(amount)::varchar from {relation}", fetch="one")
        assert result[0] == "3.75"

        relation = relation_from_name(project.adapter, "parquet_empty")
        result = project.run_sql(f"select count(*) from {relation}", fetch="one")
        assert result[0] == 0
        column_type = project.run_sql(
            f"select column_type from (describe {relation}) where column_name = 'amount'",
            fetch="one",
        )
        assert column_type[0] == "DECIMAL(10,2)"

        relation = relation_from_name(project.adapter, "parquet_read_options")
        column_type = project.run_sql(
            f"select typeof(amount) from {relation} limit 1", fetch="one"
        )
        assert column_type[0] == "VARCHAR"
