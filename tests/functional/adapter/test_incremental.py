from dbt.tests.adapter.incremental.test_incremental_unique_id import (
    BaseIncrementalUniqueKey,
)
from dbt.tests.adapter.incremental.test_incremental_predicates import (
    BaseIncrementalPredicates,
)
from dbt.tests.adapter.incremental.test_incremental_on_schema_change import (
    BaseIncrementalOnSchemaChange,
    BaseIncrementalOnSchemaChangeSetup
)
from dbt.artifacts.schemas.results import RunStatus
from dbt.tests.util import run_dbt, check_relations_equal, relation_from_name
import duckdb
import pytest
from packaging.version import Version


class doUniqueKey(BaseIncrementalUniqueKey):
    def test__bad_unique_key_list(self, project):
        """expect compilation error from unique key not being a column"""

        (status, exc) = self.fail_to_build_inc_missing_unique_key_column(
            incremental_model_name="not_found_unique_key_list"
        )

        assert status == RunStatus.Error
        # MotherDuck has a `dbt_temp` workaround for incremental runs which causes this test to fail
        # because the error message is being truncated with DuckDB >= 1.2.0
        if not project.adapter.config.credentials.is_motherduck:
            assert "thisisnotacolumn" in exc.lower()


class TestIncrementalPredicates(BaseIncrementalPredicates):
    pass


class TestIncrementalOnSchemaChange(BaseIncrementalOnSchemaChange):     
    pass
    

models__incremental_append_new_columns_with_space = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='append_new_columns'
    )
}}

{% set string_type = dbt.type_string() %}

WITH source_data AS (SELECT * FROM {{ ref('model_a') }} )

{% if is_incremental()  %}

SELECT id,
       cast(field1 as {{string_type}}) as field1,
       cast(field2 as {{string_type}}) as field2,
       cast(field3 as {{string_type}}) as "field 3",
       cast(field4 as {{string_type}}) as "field 4"
FROM source_data WHERE id NOT IN (SELECT id from {{ this }} )

{% else %}

SELECT id,
       cast(field1 as {{string_type}}) as field1,
       cast(field2 as {{string_type}}) as field2
FROM source_data where id <= 3

{% endif %}
"""

class TestIncrementalOnSchemaChangeQuotingFalse(BaseIncrementalOnSchemaChangeSetup):     
    """ We need a new class based on the _Setup base class to allow project config change without repeating all other tests"""
    @pytest.fixture(scope="class")
    def models(self):
        """ Override the models test fixture with the custom one injected """ 
        # Get the original models dict
        mods = dict(BaseIncrementalOnSchemaChange.models.__wrapped__(self))
        # Add the custom model
        mods["incremental_append_new_columns_with_space.sql"] = models__incremental_append_new_columns_with_space
        return mods
        
    
    def run_twice_and_return_status(self, select, expect_pass_2nd_run):
        """Two runs of the specified models - return the status and message from the second"""
        run_dbt(
            ["run", "--select", select, "--full-refresh"],
            expect_pass=True,
        )
        run_result = run_dbt(
            ["run", "--select", select], expect_pass=expect_pass_2nd_run
        ).results[-1]
        return run_result.status, run_result.message

        
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"quoting": {"identifier": False}}
        
    
    def test__handle_identifier_quoting_config_false(self, project):        
        # it should fail if quoting is set to false
        (status, exc) = self.run_twice_and_return_status(
            select="model_a incremental_append_new_columns_with_space",
            expect_pass_2nd_run=False
        )
        assert status == RunStatus.Error

class TestIncrementalOnSchemaChangeQuotingTrue(BaseIncrementalOnSchemaChangeSetup):     
    """ We need a new class based on the _Setup base class to allow project config change without repeating all other tests"""
    @pytest.fixture(scope="class")
    def models(self):
        """ Override the models test fixture with the custom one injected """ 
        # Get the original models dict
        mods = dict(BaseIncrementalOnSchemaChange.models.__wrapped__(self))
        # Add the custom model
        mods["incremental_append_new_columns_with_space.sql"] = models__incremental_append_new_columns_with_space
        return mods
        
    
    def run_twice_and_return_status(self, select, expect_pass_2nd_run):
        """Two runs of the specified models - return the status and message from the second"""
        run_dbt(
            ["run", "--select", select, "--full-refresh"],
            expect_pass=True,
        )
        run_result = run_dbt(
            ["run", "--select", select], expect_pass=expect_pass_2nd_run
        ).results[-1]
        return run_result.status, run_result.message

        
    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"quoting": {"identifier": True}}
        
    
    def test__handle_identifier_quoting_config_false(self, project):        
        # it should fail if quoting is set to false
        (status, exc) = self.run_twice_and_return_status(
            select="model_a incremental_append_new_columns_with_space",
            expect_pass_2nd_run=True
        )
        assert status == RunStatus.Success


# sync_all_columns also changes the type of existing columns; the default
# alter_column_type adds, copies, drops and renames, which DuckDB cannot commit
models__incremental_sync_all_columns_type_change = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns'
    )
}}

{% if is_incremental() %}

select 2 as id,
       'twenty' as amount,
       cast(2.5 as double) as "unit price",
       'n' as note

{% else %}

select 1 as id,
       10 as amount,
       5 as "unit price",
       'a' as label

{% endif %}
"""


@pytest.mark.skip_database_type(
    "ducklake", reason="DuckLake only allows a limited set of column type promotions"
)
class TestIncrementalSyncAllColumnsTypeChange:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "incremental_sync_all_columns_type_change.sql": models__incremental_sync_all_columns_type_change,
        }

    def test_sync_all_columns_changes_column_types(self, project):
        run_dbt(["run"])
        run_dbt(["run"])

        relation = relation_from_name(project.adapter, "incremental_sync_all_columns_type_change")
        columns = project.run_sql(f"describe {relation}", fetch="all")
        assert [(row[0], row[1]) for row in columns] == [
            ("id", "INTEGER"),
            ("amount", "VARCHAR"),
            ("unit price", "DOUBLE"),
            ("note", "VARCHAR"),
        ]
        rows = project.run_sql(f"select * from {relation} order by id", fetch="all")
        assert rows == [(1, "10", 5.0, None), (2, "twenty", 2.5, "n")]


# sync_all_columns alters the existing table, which still has its indexes, and DuckDB
# refuses to drop a column or change its type on a table that has an index (#919)
models__sync_index_removes_column = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['id']}]
    )
}}

{% if is_incremental() %}

select 1 as id, 11 as amount
union all
select 2 as id, 20 as amount

{% else %}

select 1 as id, 10 as amount, 'x' as note

{% endif %}
"""

models__sync_unique_index_removes_column = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['id'], 'unique': True}]
    )
}}

{% if is_incremental() %}

select 2 as id, 20 as amount

{% else %}

select 1 as id, 10 as amount, 'x' as note

{% endif %}
"""

models__sync_index_changes_type = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['id']}]
    )
}}

{% if is_incremental() %}

select 2 as id, 'twenty' as amount

{% else %}

select 1 as id, 10 as amount

{% endif %}
"""

models__sync_index_adds_column = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['id']}]
    )
}}

{% if is_incremental() %}

select 2 as id, 20 as amount, 'y' as note

{% else %}

select 1 as id, 10 as amount

{% endif %}
"""

models__sync_index_on_removed_column = """
{{
    config(
        materialized='incremental',
        unique_key='id',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['note']}]
    )
}}

{% if is_incremental() %}

select 2 as id, 20 as amount

{% else %}

select 1 as id, 10 as amount, 'x' as note

{% endif %}
"""

# no unique_key, so the incremental run appends id 1 again and the unique index rejects it
models__sync_index_insert_fails = """
{{
    config(
        materialized='incremental',
        on_schema_change='sync_all_columns',
        indexes=[{'columns': ['id'], 'unique': True}]
    )
}}

{% if is_incremental() %}

select 1 as id, 20 as amount

{% else %}

select 1 as id, 10 as amount, 'x' as note

{% endif %}
"""


@pytest.mark.skip_database_type("ducklake", reason="DuckLake does not support indexes")
class TestIncrementalSyncAllColumnsWithIndex:
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "sync_index_removes_column.sql": models__sync_index_removes_column,
            "sync_unique_index_removes_column.sql": models__sync_unique_index_removes_column,
            "sync_index_changes_type.sql": models__sync_index_changes_type,
            "sync_index_adds_column.sql": models__sync_index_adds_column,
            "sync_index_on_removed_column.sql": models__sync_index_on_removed_column,
            "sync_index_insert_fails.sql": models__sync_index_insert_fails,
        }

    def table_state(self, project, name):
        relation = relation_from_name(project.adapter, name)
        columns = project.run_sql(f"describe {relation}", fetch="all")
        rows = project.run_sql(f"select * from {relation} order by id", fetch="all")
        indexes = project.run_sql(
            f"""
            select index_name, is_unique from duckdb_indexes()
            where schema_name = '{project.test_schema}' and table_name = '{name}'
            """,
            fetch="all",
        )
        return [(row[0], row[1]) for row in columns], rows, [tuple(row) for row in indexes]

    def test_removes_column(self, project):
        name = "sync_index_removes_column"
        run_dbt(["run", "--select", name])
        run_dbt(["run", "--select", name])

        columns, rows, indexes = self.table_state(project, name)
        assert columns == [("id", "INTEGER"), ("amount", "INTEGER")]
        assert rows == [(1, 11), (2, 20)]
        assert [is_unique for _, is_unique in indexes] == [False]

    def test_removes_column_with_unique_index(self, project):
        name = "sync_unique_index_removes_column"
        run_dbt(["run", "--select", name])
        run_dbt(["run", "--select", name])

        columns, rows, indexes = self.table_state(project, name)
        assert columns == [("id", "INTEGER"), ("amount", "INTEGER")]
        assert rows == [(1, 10), (2, 20)]
        assert [is_unique for _, is_unique in indexes] == [True]

    def test_changes_column_type(self, project):
        name = "sync_index_changes_type"
        run_dbt(["run", "--select", name])
        run_dbt(["run", "--select", name])

        columns, rows, indexes = self.table_state(project, name)
        assert columns == [("id", "INTEGER"), ("amount", "VARCHAR")]
        assert rows == [(1, "10"), (2, "twenty")]
        assert [is_unique for _, is_unique in indexes] == [False]

    def test_adding_column_keeps_index(self, project):
        name = "sync_index_adds_column"
        run_dbt(["run", "--select", name])
        _, _, indexes_before = self.table_state(project, name)
        run_dbt(["run", "--select", name])

        columns, rows, indexes = self.table_state(project, name)
        assert columns == [("id", "INTEGER"), ("amount", "INTEGER"), ("note", "VARCHAR")]
        assert rows == [(1, 10, None), (2, 20, "y")]
        # the index name carries its creation time, so the same name means it was not rebuilt
        assert indexes == indexes_before

    @pytest.mark.skip_profile("md", reason="The md profile disables transactions")
    def test_failed_sync_leaves_table_unchanged(self, project):
        # the index is on the removed column, which DuckDB cannot drop in the transaction
        # that dropped the index (duckdb/duckdb#24086), and which the config still indexes
        name = "sync_index_on_removed_column"
        run_dbt(["run", "--select", name])
        before = self.table_state(project, name)
        run_dbt(["run", "--select", name], expect_pass=False)

        assert self.table_state(project, name) == before

    @pytest.mark.skip_profile("md", reason="The md profile disables transactions")
    def test_failed_insert_after_sync_leaves_table_unchanged(self, project):
        name = "sync_index_insert_fails"
        run_dbt(["run", "--select", name])
        before = self.table_state(project, name)
        result = run_dbt(["run", "--select", name], expect_pass=False)

        assert "Duplicate key" in str(result.results[0].message)
        assert self.table_state(project, name) == before


# Test models for merge strategy testing
_model_source = """
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
"""

_model_updates = """
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
"""

# Debug model to check the compiled SQL
_merge_debug = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id'
) }}

SELECT 1 AS id, 'test' AS name
"""

# Basic merge configurations
_merge_basic_update = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id'
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_with_conditions = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_condition="DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age",
    merge_insert_condition="DBT_INTERNAL_SOURCE.age > 25"
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_with_update_columns = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_columns=['name', 'age']
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_with_exclude_columns = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_exclude_columns=['job']
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_with_set_expressions = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_set_expressions={'updated_at': 'CURRENT_TIMESTAMP', 'version': 'COALESCE(DBT_INTERNAL_DEST.version, 0) + 1'}
) }}

SELECT id, name, age, job, CURRENT_TIMESTAMP AS updated_at, 1 AS version
FROM (
{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
)
"""

_merge_with_returning = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_returning_columns=['id', 'name']
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_custom_clauses = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age'},
            {'action': 'delete', 'condition': 'DBT_INTERNAL_SOURCE.job = \\'Manager\\''}
        ],
        'when_not_matched': [
            {'action': 'insert', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_SOURCE.age > 25'}
        ]
    }
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

# Validation test models
_merge_invalid_condition_type = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_condition=123
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_invalid_columns_type = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_columns='not_a_list'
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_invalid_set_expressions_type = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_set_expressions=['not', 'a', 'dict']
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_conflicting_configs = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_condition="age > 25",
    merge_clauses={
        'when_matched': [{'action': 'update', 'mode': 'by_name'}]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_invalid_clauses_type = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses='not_a_dict'
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_empty_clauses = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={}
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_invalid_clause_list = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': 'not_a_list'
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_invalid_clause_element = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': ['not_a_dict']
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

# DuckLake restriction test models
_merge_ducklake_multiple_updates = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age'},
            {'action': 'update', 'mode': 'explicit', 'update': {'include': ['name']}, 'condition': 'DBT_INTERNAL_SOURCE.name != DBT_INTERNAL_DEST.name'}
        ],
        'when_not_matched': [
            {'action': 'insert', 'mode': 'by_name'}
        ]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_ducklake_update_delete = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age'},
            {'action': 'delete', 'condition': 'DBT_INTERNAL_SOURCE.job = \\'Manager\\''}
        ],
        'when_not_matched': [
            {'action': 'insert', 'mode': 'by_name'}
        ]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_ducklake_cross_clause_actions = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name'}
        ],
        'when_not_matched': [
            {'by': 'source', 'action': 'delete'}
        ]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_ducklake_multiple_not_matched_actions = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_not_matched': [
            {'by': 'source', 'action': 'update', 'set_expressions': {'name': "'Missing'"}},
            {'by': 'source', 'action': 'delete'}
        ]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""

_merge_ducklake_valid_single_update = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_clauses={
        'when_matched': [
            {'action': 'update', 'mode': 'by_name', 'condition': 'DBT_INTERNAL_DEST.age < DBT_INTERNAL_SOURCE.age'}
        ],
        'when_not_matched': [
            {'action': 'insert', 'mode': 'by_name'}
        ]
    }
) }}

SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
"""


_merge_using_columns = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    merge_on_using_columns=['id']
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

_merge_using_columns_with_predicates = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    merge_on_using_columns=['id'],
    incremental_predicates=["DBT_INTERNAL_DEST.age < 30"]
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 26 AS age, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 28 AS age, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name, 25 AS age, 'Engineer' AS job
UNION ALL
SELECT 2 AS id, 'Bob' AS name, 30 AS age, 'Manager' AS job
UNION ALL
SELECT 3 AS id, 'Charlie' AS name, 35 AS age, 'Director' AS job
{% endif %}
"""

# The incremental run selects a column the target lacks; on_schema_change defaults to ignore
_merge_new_column_ignored = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id'
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name
UNION ALL
SELECT 2 AS id, 'Bob' AS name
{% endif %}
"""

# Same, with an explicit update column list: the update names its columns and the insert is BY NAME
_merge_new_column_ignored_update_columns = """
{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    merge_update_columns=['name']
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'Alice Updated' AS name, 'Senior Engineer' AS job
UNION ALL
SELECT 4 AS id, 'Diana' AS name, 'Designer' AS job
{% else %}
SELECT 1 AS id, 'Alice' AS name
UNION ALL
SELECT 2 AS id, 'Bob' AS name
{% endif %}
"""


class TestIncrementalMerge:
    """Test class for DuckDB merge incremental strategy configurations"""
    
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "merge_debug.sql": _merge_debug,
            "merge_basic_update.sql": _merge_basic_update,
            "merge_with_conditions.sql": _merge_with_conditions,
            "merge_with_update_columns.sql": _merge_with_update_columns,
            "merge_with_exclude_columns.sql": _merge_with_exclude_columns,
            "merge_with_set_expressions.sql": _merge_with_set_expressions,
            "merge_with_returning.sql": _merge_with_returning,
            "merge_custom_clauses.sql": _merge_custom_clauses,
            "merge_using_columns.sql": _merge_using_columns,
            "merge_using_columns_with_predicates.sql": _merge_using_columns_with_predicates,
            "merge_new_column_ignored.sql": _merge_new_column_ignored,
            "merge_new_column_ignored_update_columns.sql": _merge_new_column_ignored_update_columns,
        }

    def test_merge_debug(self, project):
        """Debug test to check what SQL is generated"""
        # First run should work (creates table)
        run_dbt(["run", "--select", "merge_debug"], expect_pass=True)
        
        # Second run should do incremental merge 
        result = run_dbt(["run", "--select", "merge_debug"], expect_pass=True)
        print("DEBUG - Merge SQL works correctly!")

    def test_merge_basic_update(self, project):
        """Test basic merge functionality with default update behavior"""
        # Initial run
        run_dbt(["run", "--select", "merge_basic_update"], expect_pass=True)
        
        # Verify initial data
        relation = relation_from_name(project.adapter, "merge_basic_update")
        result = project.run_sql(f"SELECT COUNT(*) as count FROM {relation}", fetch="one")
        assert result[0] == 3
        
        # Incremental run - should update Alice and insert Diana
        run_dbt(["run", "--select", "merge_basic_update"], expect_pass=True)
        
        # Verify final data
        result = project.run_sql(f"SELECT COUNT(*) as count FROM {relation}", fetch="one")
        assert result[0] == 4  # 3 original + 1 new (Diana)
        
        # Check Alice was updated
        alice = project.run_sql(f"SELECT name FROM {relation} WHERE id = 1", fetch="one")
        assert alice[0] == "Alice Updated"

    def test_merge_with_conditions(self, project):
        """Test merge with update and insert conditions"""
        run_dbt(["run", "--select", "merge_with_conditions"], expect_pass=True)
        run_dbt(["run", "--select", "merge_with_conditions"], expect_pass=True)
        
        relation = relation_from_name(project.adapter, "merge_with_conditions")
        result = project.run_sql(f"SELECT COUNT(*) as count FROM {relation}", fetch="one")
        # Should have 4 rows (Diana should be inserted as age > 25)
        assert result[0] == 4

    def test_merge_with_update_columns(self, project):
        """Test merge with specific update columns"""
        run_dbt(["run", "--select", "merge_with_update_columns"], expect_pass=True)
        run_dbt(["run", "--select", "merge_with_update_columns"], expect_pass=True)
        
        relation = relation_from_name(project.adapter, "merge_with_update_columns")
        # Check that specified columns were updated
        alice = project.run_sql(f"SELECT name, age FROM {relation} WHERE id = 1", fetch="one")
        assert alice[0] == "Alice Updated"
        assert alice[1] == 26
        
    def test_merge_with_exclude_columns(self, project):
        """Test merge with excluded columns"""
        run_dbt(["run", "--select", "merge_with_exclude_columns"], expect_pass=True)
        run_dbt(["run", "--select", "merge_with_exclude_columns"], expect_pass=True)
        
        relation = relation_from_name(project.adapter, "merge_with_exclude_columns")
        # Check that job column was not updated (excluded)
        alice = project.run_sql(f"SELECT job FROM {relation} WHERE id = 1", fetch="one")
        assert alice[0] == "Engineer"  # Should remain original value

    def test_merge_with_set_expressions(self, project):
        """Test merge with custom set expressions"""
        run_dbt(["run", "--select", "merge_with_set_expressions"], expect_pass=True)
        run_dbt(["run", "--select", "merge_with_set_expressions"], expect_pass=True)
        
        relation = relation_from_name(project.adapter, "merge_with_set_expressions")
        # Check that custom expressions were applied
        alice = project.run_sql(f"SELECT version, updated_at FROM {relation} WHERE id = 1", fetch="one")
        assert alice[0] == 2  # version should be incremented
        assert alice[1] is not None  # updated_at should be set

    @pytest.mark.skip_database_type("ducklake", reason="DuckLake does not support RETURNING")
    def test_merge_with_returning(self, project):
        """Test merge with returning columns"""
        run_dbt(["run", "--select", "merge_with_returning"], expect_pass=True)
        run_dbt(["run", "--select", "merge_with_returning"], expect_pass=True)
        
        # This test mainly verifies the SQL compiles and runs without error
        relation = relation_from_name(project.adapter, "merge_with_returning")
        result = project.run_sql(f"SELECT COUNT(*) as count FROM {relation}", fetch="one")
        assert result[0] == 4

    @pytest.mark.skip_database_type(
        "ducklake", reason="DuckLake supports only one MERGE update or delete action"
    )
    def test_merge_custom_clauses(self, project):
        """Test merge with custom when_matched and when_not_matched clauses"""
        run_dbt(["run", "--select", "merge_custom_clauses"], expect_pass=True)
        run_dbt(["run", "--select", "merge_custom_clauses"], expect_pass=True)
        
        relation = relation_from_name(project.adapter, "merge_custom_clauses")
        # Alice should be updated (age condition met), Diana should be inserted (age > 25)
        # Bob and Charlie remain unchanged (not in source data)
        result = project.run_sql(f"SELECT COUNT(*) as count FROM {relation}", fetch="one")
        assert result[0] == 4  # Original 3 + 1 (Diana inserted)
        
        # Verify Alice was updated 
        alice = project.run_sql(f"SELECT name FROM {relation} WHERE id = 1", fetch="one")
        assert alice[0] == "Alice Updated"
        
        # Verify Bob still exists (wasn't deleted because not in source data)
        bob = project.run_sql(f"SELECT COUNT(*) as count FROM {relation} WHERE id = 2", fetch="one")
        assert bob[0] == 1

    def test_merge_using_columns(self, project):
        """Test merge joining on merge_on_using_columns instead of unique_key"""
        run_dbt(["run", "--select", "merge_using_columns"], expect_pass=True)
        run_dbt(["run", "--select", "merge_using_columns"], expect_pass=True)

        relation = relation_from_name(project.adapter, "merge_using_columns")
        rows = project.run_sql(f"SELECT id, name FROM {relation} ORDER BY id", fetch="all")
        assert rows == [(1, "Alice Updated"), (2, "Bob"), (3, "Charlie"), (4, "Diana")]

    @pytest.mark.skipif(
        Version(duckdb.__version__) < Version("1.5.0"),
        reason="MERGE USING columns with predicates hits an internal error on DuckDB 1.4.0",
    )
    def test_merge_using_columns_with_predicates(self, project):
        """merge_on_using_columns combined with incremental_predicates"""
        run_dbt(["run", "--select", "merge_using_columns_with_predicates"], expect_pass=True)
        run_dbt(["run", "--select", "merge_using_columns_with_predicates"], expect_pass=True)

        relation = relation_from_name(project.adapter, "merge_using_columns_with_predicates")
        rows = project.run_sql(f"SELECT id, name FROM {relation} ORDER BY id", fetch="all")
        assert rows == [(1, "Alice Updated"), (2, "Bob"), (3, "Charlie"), (4, "Diana")]

    @pytest.mark.parametrize(
        "model", ["merge_new_column_ignored", "merge_new_column_ignored_update_columns"]
    )
    def test_merge_new_column_ignored(self, project, model):
        """A column the model adds is left out of the target, as with the other strategies"""
        run_dbt(["run", "--select", model], expect_pass=True)
        run_dbt(["run", "--select", model], expect_pass=True)

        relation = relation_from_name(project.adapter, model)
        columns = project.run_sql(f"describe {relation}", fetch="all")
        assert [column[0] for column in columns] == ["id", "name"]
        rows = project.run_sql(f"SELECT id, name FROM {relation} ORDER BY id", fetch="all")
        assert rows == [(1, "Alice Updated"), (2, "Bob"), (4, "Diana")]


class TestIncrementalMergeValidation:
    """Test class for DuckDB merge configuration validation"""
    
    @pytest.fixture(scope="class")
    def models(self):
        return {
            "merge_invalid_condition_type.sql": _merge_invalid_condition_type,
            "merge_invalid_columns_type.sql": _merge_invalid_columns_type,
            "merge_invalid_set_expressions_type.sql": _merge_invalid_set_expressions_type,
            "merge_conflicting_configs.sql": _merge_conflicting_configs,
            "merge_invalid_clauses_type.sql": _merge_invalid_clauses_type,
            "merge_empty_clauses.sql": _merge_empty_clauses,
            "merge_invalid_clause_list.sql": _merge_invalid_clause_list,
            "merge_invalid_clause_element.sql": _merge_invalid_clause_element,
            "merge_ducklake_returning.sql": _merge_with_returning,
            "merge_ducklake_multiple_updates.sql": _merge_ducklake_multiple_updates,
            "merge_ducklake_update_delete.sql": _merge_ducklake_update_delete,
            "merge_ducklake_cross_clause_actions.sql": _merge_ducklake_cross_clause_actions,
            "merge_ducklake_multiple_not_matched_actions.sql": _merge_ducklake_multiple_not_matched_actions,
            "merge_ducklake_valid_single_update.sql": _merge_ducklake_valid_single_update,
        }

    def test_invalid_condition_type(self, project):
        """Test validation fails for non-string condition"""
        # First run creates the table
        run_dbt(["run", "--select", "merge_invalid_condition_type"], expect_pass=True)
        # Second run should trigger validation and fail
        result = run_dbt(["run", "--select", "merge_invalid_condition_type"], expect_pass=False)
        assert "merge_update_condition must be a string, found: 123" in str(result.results[0].message)

    def test_invalid_columns_type(self, project):
        """Test validation fails for non-list columns"""
        run_dbt(["run", "--select", "merge_invalid_columns_type"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_invalid_columns_type"], expect_pass=False)
        assert "merge_update_columns must be a list" in str(result.results[0].message)

    def test_invalid_set_expressions_type(self, project):
        """Test validation fails for non-dict set expressions"""
        run_dbt(["run", "--select", "merge_invalid_set_expressions_type"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_invalid_set_expressions_type"], expect_pass=False)
        assert "merge_update_set_expressions must be a dictionary, found: ['not', 'a', 'dict']" in str(result.results[0].message)

    def test_conflicting_configs(self, project):
        """Test validation fails when mixing merge_clauses with basic configs"""
        run_dbt(["run", "--select", "merge_conflicting_configs"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_conflicting_configs"], expect_pass=False)
        assert "basic merge configurations will be ignored" in str(result.results[0].message)
        assert "merge_update_condition" in str(result.results[0].message)

    def test_invalid_clauses_type(self, project):
        """Test validation fails for non-dict merge_clauses"""
        run_dbt(["run", "--select", "merge_invalid_clauses_type"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_invalid_clauses_type"], expect_pass=False)
        assert "merge_clauses must be a dictionary, found: not_a_dict" in str(result.results[0].message)

    def test_empty_clauses(self, project):
        """Test validation fails for empty merge_clauses"""
        run_dbt(["run", "--select", "merge_empty_clauses"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_empty_clauses"], expect_pass=False)
        assert "must contain at least one of 'when_matched' or 'when_not_matched'" in str(result.results[0].message)

    def test_invalid_clause_list(self, project):
        """Test validation fails for non-list clause values"""
        run_dbt(["run", "--select", "merge_invalid_clause_list"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_invalid_clause_list"], expect_pass=False)
        assert "when_matched must be a list" in str(result.results[0].message)

    def test_invalid_clause_element(self, project):
        """Test validation fails for non-dict clause elements"""
        run_dbt(["run", "--select", "merge_invalid_clause_element"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_invalid_clause_element"], expect_pass=False)
        assert "elements must be dictionaries, found: not_a_dict" in str(result.results[0].message)

    @pytest.mark.skip_database_type(
        "duckdb", reason="This test validates a DuckLake-specific MERGE restriction"
    )
    def test_ducklake_returning(self, project):
        """Test DuckLake restriction fails for RETURNING."""
        run_dbt(["run", "--select", "merge_ducklake_returning"], expect_pass=True)
        result = run_dbt(["run", "--select", "merge_ducklake_returning"], expect_pass=False)
        assert "DuckLake MERGE restrictions" in str(result.results[0].message)
        assert "merge_returning_columns is not supported" in str(result.results[0].message)

    @pytest.mark.skip_database_type(
        "duckdb", reason="This test validates a DuckLake-specific MERGE restriction"
    )
    @pytest.mark.parametrize(
        "model_name",
        [
            "merge_ducklake_multiple_updates",
            "merge_ducklake_update_delete",
            "merge_ducklake_cross_clause_actions",
            "merge_ducklake_multiple_not_matched_actions",
        ],
    )
    def test_ducklake_multiple_update_delete_actions(self, project, model_name):
        """Test DuckLake restriction fails for multiple UPDATE/DELETE actions."""
        run_dbt(["run", "--select", model_name], expect_pass=True)
        result = run_dbt(["run", "--select", model_name], expect_pass=False)
        assert "DuckLake MERGE restrictions" in str(result.results[0].message)
        assert "Found 2 UPDATE/DELETE actions" in str(result.results[0].message)

    def test_ducklake_valid_single_update(self, project):
        """Test DuckLake accepts single UPDATE action"""
        run_dbt(["run", "--select", "merge_ducklake_valid_single_update"], expect_pass=True)
        run_dbt(["run", "--select", "merge_ducklake_valid_single_update"], expect_pass=True)
        # This should always pass, whether ducklake or not


_delete_insert_composite_key_predicate = """
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['id', 'event_date'],
    incremental_predicates=["updated_at >= '2023-01-01'"]
) }}

{% if is_incremental() %}
SELECT 1 AS id, DATE '2024-01-01' AS event_date, TIMESTAMP '2024-01-05' AS updated_at, 'new' AS status
UNION ALL
SELECT 2 AS id, DATE '2024-01-01' AS event_date, TIMESTAMP '2024-01-05' AS updated_at, 'new' AS status
{% else %}
SELECT 1 AS id, DATE '2024-01-01' AS event_date, TIMESTAMP '2024-01-02' AS updated_at, 'old' AS status
UNION ALL
SELECT 1 AS id, DATE '2024-01-02' AS event_date, TIMESTAMP '2024-01-02' AS updated_at, 'old' AS status
UNION ALL
SELECT 2 AS id, DATE '2024-01-01' AS event_date, TIMESTAMP '2022-01-02' AS updated_at, 'old' AS status
{% endif %}
"""

_delete_insert_or_predicate = """
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='id',
    incremental_predicates=["region = 'CA' or region = 'US'"]
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'US' AS region, 'new' AS status
{% else %}
SELECT 1 AS id, 'US' AS region, 'old' AS status
UNION ALL
SELECT 2 AS id, 'US' AS region, 'old' AS status
UNION ALL
SELECT 3 AS id, 'EU' AS region, 'old' AS status
{% endif %}
"""

_delete_insert_composite_key_or_predicate = """
{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['id', 'region'],
    incremental_predicates=["region = 'CA' or region = 'US'"]
) }}

{% if is_incremental() %}
SELECT 1 AS id, 'US' AS region, 'new' AS status
{% else %}
SELECT 1 AS id, 'US' AS region, 'old' AS status
UNION ALL
SELECT 2 AS id, 'US' AS region, 'old' AS status
UNION ALL
SELECT 3 AS id, 'EU' AS region, 'old' AS status
{% endif %}
"""


class TestIncrementalDeleteInsertPredicates:
    """incremental_predicates with the delete+insert strategy"""

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "delete_insert_composite_key_predicate.sql": _delete_insert_composite_key_predicate,
            "delete_insert_or_predicate.sql": _delete_insert_or_predicate,
            "delete_insert_composite_key_or_predicate.sql": _delete_insert_composite_key_or_predicate,
        }

    def test_composite_key_with_unqualified_predicate(self, project):
        """An unqualified column in a predicate refers to the target table"""
        run_dbt(["run", "--select", "delete_insert_composite_key_predicate"])
        run_dbt(["run", "--select", "delete_insert_composite_key_predicate"])

        relation = relation_from_name(project.adapter, "delete_insert_composite_key_predicate")
        rows = project.run_sql(
            f"SELECT id, CAST(event_date AS VARCHAR), status FROM {relation} ORDER BY ALL",
            fetch="all",
        )
        # (2, 2024-01-01) was updated before 2023, so the predicate keeps the old row
        assert rows == [
            (1, "2024-01-01", "new"),
            (1, "2024-01-02", "old"),
            (2, "2024-01-01", "new"),
            (2, "2024-01-01", "old"),
        ]

    @pytest.mark.parametrize(
        "model_name",
        ["delete_insert_or_predicate", "delete_insert_composite_key_or_predicate"],
    )
    def test_predicate_with_or_only_deletes_matching_keys(self, project, model_name):
        """A predicate containing OR must not delete rows whose key is not in the new data"""
        run_dbt(["run", "--select", model_name])
        run_dbt(["run", "--select", model_name])

        relation = relation_from_name(project.adapter, model_name)
        rows = project.run_sql(
            f"SELECT id, region, status FROM {relation} ORDER BY id", fetch="all"
        )
        assert rows == [(1, "US", "new"), (2, "US", "old"), (3, "EU", "old")]
