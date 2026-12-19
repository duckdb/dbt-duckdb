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


upstream_model_sql = """
{{ config(materialized="external", format="parquet", options={"partition_by": "amount, flag"}) }}
select 1 as id, 1.50::decimal(10,2) as amount, true as flag
"""

upstream_read_options_sql = """
{{ config(
    materialized="external",
    format="parquet",
    options={"partition_by": "amount, flag"},
    parquet_read_options={"union_by_name": false, "hive_types": {"amount": "VARCHAR"}},
) }}
select 1 as id, 1.50::decimal(10,2) as amount, true as flag
"""

upstream_yaml_schema = """
version: 2
models:
  - name: upstream_yaml
    columns:
      - name: amount
        data_type: decimal(10,2)
      - name: flag
        data_type: boolean
  - name: upstream_read_options
    columns:
      - name: amount
        data_type: decimal(10,2)
      - name: flag
        data_type: boolean
"""


class TestUpstreamExternalPartitionTypesPersistent:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        base = tmp_path_factory.getbasetemp() / "upstream_partition_persistent"
        os.mkdir(base)
        dbt_profile_target["path"] = str(base / "upstream_types.duckdb")
        dbt_profile_target["external_root"] = str(base)
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": upstream_model_sql,
            "downstream.sql": 'select * from {{ ref("upstream") }}',
        }

    def test_persistent_view_preserves_partition_types(self, project):
        run_dbt()
        run_dbt(["run", "--select", "downstream"])

        for name in ("upstream", "downstream"):
            rel = relation_from_name(project.adapter, name)
            types = {
                row[0]: row[1]
                for row in project.run_sql(
                    f"select column_name, column_type from (describe {rel})", fetch="all"
                )
            }
            assert types["amount"] == "DECIMAL(10,2)", name
            assert types["flag"] == "BOOLEAN", name


class TestUpstreamExternalPartitionTypesYaml:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / "upstream_partition_yaml")
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "schema.yml": upstream_yaml_schema,
            "upstream_yaml.sql": upstream_model_sql,
            "downstream_yaml.sql": 'select * from {{ ref("upstream_yaml") }}',
            "upstream_read_options.sql": upstream_read_options_sql,
            "downstream_read_options.sql": 'select * from {{ ref("upstream_read_options") }}',
            "upstream_no_types.sql": upstream_model_sql,
            "downstream_no_types.sql": 'select * from {{ ref("upstream_no_types") }}',
        }

    def test_fresh_db_uses_yaml_and_respects_read_options(self, project):
        from dbt.adapters.duckdb.connections import DuckDBConnectionManager

        run_dbt()
        DuckDBConnectionManager.close_all_connections()
        run_dbt(
            [
                "run",
                "--select",
                "downstream_yaml",
                "downstream_read_options",
                "downstream_no_types",
            ]
        )

        def col_types(model_name):
            rel = relation_from_name(project.adapter, model_name)
            return {
                row[0]: row[1]
                for row in project.run_sql(
                    f"select column_name, column_type from (describe {rel})", fetch="all"
                )
            }

        yaml_types = col_types("downstream_yaml")
        assert yaml_types["amount"] == "DECIMAL(10,2)"
        assert yaml_types["flag"] == "BOOLEAN"

        # Explicit hive_types in parquet_read_options disables automatic hive_types
        # so DuckDB applies only the user's explicit map (amount=VARCHAR) and
        # falls back to inference for the remaining partition column (flag=VARCHAR)
        override_types = col_types("downstream_read_options")
        assert override_types["amount"] == "VARCHAR"
        assert override_types["flag"] == "VARCHAR"

        # No YAML data_type on a fresh DB falls back cleanly without error
        fallback_types = col_types("downstream_no_types")
        assert "amount" in fallback_types and "flag" in fallback_types
