{% materialization incremental, adapter="duckdb", supported_languages=['sql', 'python'] -%}

  {%- set language = model['language'] -%}
  -- relations
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set intermediate_relation = make_intermediate_relation(target_relation)-%}
  {%- set backup_relation_type = 'table' if existing_relation is none or existing_relation.is_materialized_view else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}

  -- configs
  {%- set unique_key = config.get('unique_key') -%}
  {%- set full_refresh_mode = (should_full_refresh() or existing_relation.is_view or existing_relation.is_materialized_view) -%}
  {%- set on_schema_change = incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') -%}
  {#-- Look up the strategy macro before building anything, so an invalid strategy fails the
       first run (which only creates the table) instead of only the runs after it --#}
  {%- set incremental_strategy = config.get('incremental_strategy') or 'default' -%}
  {%- set strategy_sql_macro_func = adapter.get_incremental_strategy_macro(context, incremental_strategy) -%}
  {%- set partitioned_by = none -%}
  {%- set sorted_by = none -%}
  {%- if existing_relation is none or full_refresh_mode -%}
    {%- set partitioned_by = duckdb__get_partitioned_by(target_relation, false) -%}
    {%- set sorted_by = duckdb__get_sorted_by(target_relation, false) -%}
  {%- endif -%}
  {%- set caps = adapter.catalog_capabilities(target_relation) -%}
  {#-- DuckLake partitioned/sorted creates must run in autocommit, as must DDL on
       catalogs without transaction support --#}
  {%- set skip_auto_begin = not caps.supports_transactions
      or ((partitioned_by or sorted_by) and caps.is_ducklake) -%}

  -- the temp_ and backup_ relations should not already exist in the database; get_relation
  -- will return None in that case. Otherwise, we get a relation that we can drop
  -- later, before we try to use this name for the current operation. This has to happen before
  -- BEGIN, in a separate transaction
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation)-%}
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
   -- grab current tables grants config for comparision later on
  {% set grant_config = config.get('grants') %}
  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {% set to_drop = [] %}
  {% set dropped_dependents = [] %}
  {% set reload_or_rebuild = false %}
   -- if not using a temporary table we will update the temp relation to use a different temp schema ("dbt_temp" by default)
   -- for microbatch with concurrent batches, include batch timestamps in the identifier to avoid collisions
  {%- set batch_id = adapter.batch_id_for_model(model) -%}
  {% set temporary_relation = duckdb__dispatch_temporary_relation(target_relation, batch_id) %}
  {% set temp_relation = temporary_relation.relation %}
  {% set temporary = temporary_relation.temporary %}
  {% if not temporary %}
    {% do to_drop.append(temp_relation) %}
  {% endif %}
  {% set python_staging_relation = none %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}
  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if existing_relation is none %}
    {% set build_sql = create_table_as(False, target_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) %}
  {% elif full_refresh_mode and (has_foreign_key_constraints(existing_relation)
      or (not caps.supports_rename and language == 'sql')) %}
    {#-- Tables with foreign keys must not be renamed (see has_foreign_key_constraints).
         Catalogs without rename support (DuckLake by default) build under the final
         name so physical paths do not retain intermediate suffixes, which also avoids
         the intermediate-table rename that fails intermittently under concurrent
         DuckLake commits ("Table with name X__dbt_tmp does not exist", #748).
         Python models keep the build-and-rename swap: their cursor does not see a
         drop made inside this transaction (#910). --#}
    {% if duckdb__get_mv_triggers_on(existing_relation) %}
      {#-- Materialized views watch the table: build beside it to reload it in place --#}
      {% set build_sql = create_table_as(False, intermediate_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) %}
      {% set reload_or_rebuild = true %}
    {% else %}
      {% set replace = duckdb__can_create_or_replace(existing_relation, target_relation, language, partitioned_by, sorted_by) %}
      {% do duckdb__mv_prepare_drop(existing_relation) %}
      {% if not replace %}
        {% set dropped_dependents = drop_relation_for_rebuild(existing_relation) %}
      {% endif %}
      {% set build_sql = create_table_as(False, target_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by, replace=replace) %}
    {% endif %}
  {% elif full_refresh_mode %}
    {% set build_sql = create_table_as(False, intermediate_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) %}
    {% set need_swap = true %}
  {% else %}
    {% if language == 'python' %}
      {#-- The Python job commits the staging relation outside this transaction, so
           post_model_hook drops it if the run fails before the drops below --#}
      {% do adapter.set_python_staging_relation(temp_relation) %}
      {% set build_python = create_table_as(temporary, temp_relation, compiled_code, language, partitioned_by=none, sorted_by=none, table_options='' if temporary else none) %}
      {% call statement("pre", language=language, auto_begin=not skip_auto_begin) %}
        {{- build_python }}
      {% endcall %}
      {# py_write_table creates a regular table for the staging relation even when it is meant to be temporary #}
      {% if temporary %}
        {% set python_staging_relation = temp_relation %}
      {% endif %}
    {% else %} {# SQL #}
      {#-- Open the transaction here when the catalog supports transactions: get_columns_in_relation
           and alter_relation_add_remove_columns run with auto_begin=False, so without this,
           process_schema_changes (and index rebuilds) would run in autocommit and not roll back
           if a schema change or the main DML fails. --#}
      {% call statement("create_temp_relation", auto_begin=not skip_auto_begin) %}
        {{- create_table_as(temporary, temp_relation, compiled_code, language, partitioned_by=none, sorted_by=none, table_options='' if temporary else none) }}
      {% endcall %}
    {% endif %}
    {% do adapter.expand_target_column_types(
             from_relation=temp_relation,
             to_relation=target_relation) %}
    {#-- Process schema changes. Returns dict of changes if successful. Use source columns for upserting/merging --#}
    {% set dest_columns = process_schema_changes(on_schema_change, temp_relation, existing_relation) %}
    {% if not dest_columns %}
      {% set dest_columns = adapter.get_columns_in_relation(existing_relation) %}
    {% endif %}

    {#-- Build the sql with the strategy macro looked up above --#}
    {% do duckdb__mv_check_incremental_strategy(target_relation, incremental_strategy) %}
    {% set incremental_predicates = config.get('predicates', none) or config.get('incremental_predicates', none) %}
    {% set strategy_arg_dict = ({'target_relation': target_relation, 'temp_relation': temp_relation, 'unique_key': unique_key, 'dest_columns': dest_columns, 'incremental_predicates': incremental_predicates }) %}
    {% set build_sql = strategy_sql_macro_func(strategy_arg_dict) %}
    {% set language = "sql" %}

  {% endif %}

  {% call statement("main", language=language, auto_begin=not skip_auto_begin) %}
      {{- build_sql }}
  {% endcall %}

  {% if reload_or_rebuild %}
    {% if duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
      {% do to_drop.append(intermediate_relation) %}
    {% else %}
      {% do adapter.drop_relation(intermediate_relation) %}
      {% do duckdb__mv_prepare_drop(existing_relation) %}
      {% set dropped_dependents = drop_relation_for_rebuild(existing_relation) %}
      {% call statement("main_rebuild", language=language, auto_begin=not skip_auto_begin) %}
        {{- create_table_as(False, target_relation, compiled_code, language, partitioned_by=partitioned_by, sorted_by=sorted_by) }}
      {% endcall %}
    {% endif %}
  {% endif %}

  {% if need_swap %}
      {#-- A table with triggers can't be renamed --#}
      {% if duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
        {% do to_drop.append(intermediate_relation) %}
      {% else %}
        {#-- Drop indexes and foreign key dependents on target relation before renaming to backup to avoid dependency errors --#}
        {% do drop_indexes_on_relation(target_relation) %}
        {% if may_be_foreign_key_target(target_relation) %}
          {% set dropped_dependents = drop_foreign_key_dependents(target_relation) %}
        {% endif %}
        {% do adapter.rename_relation(target_relation, backup_relation) %}
        {% do adapter.rename_relation(intermediate_relation, target_relation) %}
        {% do to_drop.append(backup_relation) %}
      {% endif %}
  {% endif %}
  {% do restore_foreign_key_dependents(dropped_dependents) %}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {# Align order with table materialization to avoid MotherDuck alter conflicts #}
  {% if existing_relation is none or existing_relation.is_view or existing_relation.is_materialized_view or should_full_refresh() %}
    {% do create_indexes(target_relation) %}
  {% endif %}

  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  -- `COMMIT` happens here
  {% do adapter.commit() %}

  {% for rel in to_drop %}
      {# On catalogs with remote temp staging the temp relation is a real table; dropping it cascades indexes. Avoid extra ALTERs. #}
      {% if not adapter.catalog_capabilities(rel).uses_remote_temp_schema %}
        {% do drop_indexes_on_relation(rel) %}
      {% endif %}
      {% do adapter.drop_relation(rel) %}
  {% endfor %}
  {% if python_staging_relation is not none %}
    {#-- The relation is unqualified, so drop_relation cannot tell whether it resolves to a DuckLake
         catalog, which rejects CASCADE. The staging table has no dependents, so a plain drop is enough. --#}
    {% call statement('drop_python_staging_relation', auto_begin=False) -%}
      drop table if exists {{ python_staging_relation }}
    {%- endcall %}
  {% endif %}
  {% do adapter.clear_python_staging_relation() %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{%- endmaterialization %}
