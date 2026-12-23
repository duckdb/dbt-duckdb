{% materialization table, adapter="duckdb", supported_languages=['sql', 'python'] %}

  {%- set language = model['language'] -%}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') %}
  {%- set intermediate_relation =  make_intermediate_relation(target_relation) -%}
  -- the intermediate_relation should not already exist in the database; get_relation
  -- will return None in that case. Otherwise, we get a relation that we can drop
  -- later, before we try to use this name for the current operation
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  /*
      See ../view/view.sql for more information about this relation.
  */
  {%- set backup_relation_type = 'table' if existing_relation is none or existing_relation.is_materialized_view else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  -- as above, the backup_relation should not already exist
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  {%- set use_ducklake_table_workarounds = adapter.use_ducklake_table_workarounds(target_relation) -%}
  {#-- A Python model can write its data through its own cursor, which does not see a
       drop made inside this transaction, so catalogs without rename support build
       only SQL models in place --#}
  {%- set build_in_place = (not adapter.catalog_supports_rename(target_relation) and language == 'sql')
        or has_foreign_key_constraints(existing_relation) -%}
  {%- set dropped_dependents = [] -%}
  {%- set reloaded_in_place = false -%}
  -- grab current tables grants config for comparision later on
  {% set grant_config = config.get('grants') %}

  -- drop the temp relations if they exist already in the database
  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}
  {%- set partitioned_by = duckdb__get_partitioned_by(target_relation, false) -%}
  {%- set sorted_by = duckdb__get_sorted_by(target_relation, false) -%}

  {% if build_in_place %}
    {#-- Tables with foreign keys must not be renamed (see has_foreign_key_constraints).
         Catalogs that cannot rename tables into place (e.g. DuckLake, whose physical
         paths would retain intermediate suffixes) are created under their final name. --#}
    {#-- Materialized views watch the table: build beside it, then reload it in place --#}
    {% if existing_relation is not none and duckdb__get_mv_triggers_on(existing_relation) %}
      {% call statement('main', language=language, auto_begin=adapter.catalog_supports_transactions(target_relation)) -%}
        {{- create_table_as(False, intermediate_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) }}
      {%- endcall %}
      {% set reloaded_in_place = duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
      {% if not reloaded_in_place %}
        {% do adapter.drop_relation(intermediate_relation) %}
      {% endif %}
    {% endif %}
    {% if not reloaded_in_place %}
      {% set replace = duckdb__can_create_or_replace(existing_relation, target_relation, language, partitioned_by, sorted_by) %}
      {% if existing_relation is not none %}
        {% do duckdb__mv_prepare_drop(existing_relation) %}
        {% if not replace %}
          {% set dropped_dependents = drop_relation_for_rebuild(existing_relation) %}
        {% endif %}
      {% endif %}
      {% call statement('main', language=language, auto_begin=adapter.catalog_supports_transactions(target_relation)) -%}
        {{- create_table_as(False, target_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by, replace=replace) }}
      {%- endcall %}
      {% do restore_foreign_key_dependents(dropped_dependents) %}
    {% endif %}
  {% else %}
    -- build model
    {% call statement('main', language=language, auto_begin=adapter.catalog_supports_transactions(target_relation)) -%}
      {{- create_table_as(False, intermediate_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) }}
    {%- endcall %}

    -- cleanup
    {#-- A table with triggers can't be renamed --#}
    {% set reloaded_in_place = duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
    {% if not reloaded_in_place %}
      {% if existing_relation is not none %}
          {#-- Drop indexes before renaming to avoid dependency errors --#}
          {% do drop_indexes_on_relation(existing_relation) %}
          {#-- Drop foreign key dependents before renaming to avoid dependency errors --#}
          {% if (existing_relation.is_table or existing_relation.is_materialized_view) and may_be_foreign_key_target(existing_relation) %}
            {% set dropped_dependents = drop_foreign_key_dependents(existing_relation) %}
          {% endif %}
          {{ adapter.rename_relation(existing_relation, backup_relation) }}
      {% endif %}

      {{ adapter.rename_relation(intermediate_relation, target_relation) }}
      {% do restore_foreign_key_dependents(dropped_dependents) %}
    {% endif %}
  {% endif %}

  {% do create_indexes(target_relation) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}
  {% if not use_ducklake_table_workarounds %}
    {% do persist_docs(target_relation, model) %}
  {% endif %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  {% if use_ducklake_table_workarounds %}
    {# Before DuckDB 1.5.3, DuckLake could lose table ALTER metadata during rename. #}
    {% if partitioned_by %}
      {% call statement('reassert_partitioned_by', auto_begin=False) -%}
        {{ duckdb__alter_table_set_partitioned_by(target_relation, partitioned_by) }}
      {%- endcall %}
    {% endif %}
    {% if sorted_by %}
      {% call statement('reassert_sorted_by', auto_begin=False) -%}
        {{ duckdb__alter_table_set_sorted_by(target_relation, sorted_by) }}
      {%- endcall %}
    {% endif %}
    {# Pre-1.5.3 DuckLake versions can conflict when comments are persisted in the transaction. #}
    {% do persist_docs(target_relation, model) %}
  {% endif %}

  -- finally, drop the existing/backup relation after the commit
  {{ drop_relation_if_exists(backup_relation) }}
  {% if reloaded_in_place %}
    {{ drop_relation_if_exists(intermediate_relation) }}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}
