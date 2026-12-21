import os

import duckdb
import pytest
from packaging.version import Version

from dbt.adapters.duckdb import DuckDBConnectionManager
from dbt.tests.util import relation_from_name
from dbt.tests.util import run_dbt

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


# An upstream external model that is not selected is read back by
# register_upstream_external_models, which does not run the model's SQL
upstream_sql = (
    '{{ config(materialized="external", format="parquet", options={"partition_by": "amount, flag"}%s) }}'
    "\nselect 1 as id, 1.50::decimal(10,2) as amount, true as flag"
)

upstream_schema_yml = """
version: 2
models:
  - name: upstream_declared
    columns:
      - name: amount
        data_type: decimal(10,2)
      - name: flag
  - name: upstream_read_options
    columns:
      - name: amount
        data_type: decimal(10,2)
"""


def downstream(upstream):
    return '{{ config(materialized="table") }}\nselect * from {{ ref("%s") }}' % upstream


class TestUpstreamExternalPartitionTypes:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "upstream_partition_types")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": upstream_schema_yml,
            # amount has a data_type in the YAML, flag has none
            "upstream_declared.sql": upstream_sql % "",
            # no YAML at all
            "upstream_undeclared.sql": upstream_sql % "",
            # hive_types in the read options win over the YAML
            "upstream_read_options.sql": upstream_sql
            % ', parquet_read_options={"union_by_name": false, "hive_types": {"amount": "VARCHAR"}}',
            "downstream_declared.sql": downstream("upstream_declared"),
            "downstream_undeclared.sql": downstream("upstream_undeclared"),
            "downstream_read_options.sql": downstream("upstream_read_options"),
        }

    def column_types(self, project, name):
        relation = relation_from_name(project.adapter, name)
        return dict(
            project.run_sql(
                f"select column_name, column_type from (describe {relation})"
                " where column_name in ('amount', 'flag')",
                fetch="all",
            )
        )

    def test_upstream_partition_types(self, project, profile_type):
        run_dbt()
        downstream_models = "downstream_declared downstream_undeclared downstream_read_options"

        # The views the first run built keep the types the models gave the partition
        # columns, so reading the upstream models back again keeps them as well
        run_dbt(["run", "--select", downstream_models])
        typed = {"amount": "DECIMAL(10,2)", "flag": "BOOLEAN"}
        for name in (
            "upstream_declared",
            "downstream_declared",
            "upstream_undeclared",
            "downstream_undeclared",
        ):
            assert self.column_types(project, name) == typed, name
        assert self.column_types(project, "downstream_read_options")["amount"] == "VARCHAR"

        if profile_type != "memory":
            return
        # A fresh in-memory database has no views yet: only the YAML can give the types
        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", downstream_models])
        assert self.column_types(project, "downstream_declared")["amount"] == "DECIMAL(10,2)"
        assert self.column_types(project, "downstream_read_options")["amount"] == "VARCHAR"
