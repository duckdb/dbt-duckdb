{% materialization view, adapter="duckdb" %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='view') -%}
  {%- set intermediate_relation = make_intermediate_relation(target_relation) -%}
  -- the intermediate_relation should not already exist in the database; get_relation
  -- will return None in that case. Otherwise, we get a relation that we can drop
  -- later, before we try to use this name for the current operation
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  {%- set backup_relation_type = 'view' if existing_relation is none else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  -- as above, the backup_relation should not already exist
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  {%- set build_in_place = not adapter.catalog_supports_rename(target_relation) -%}
  {%- set dropped_dependents = [] -%}
  -- grab current tables grants config for comparison later on
  {% set grant_config = config.get('grants') %}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- drop the temp relations if they exist already in the database
  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if build_in_place %}
    {#-- Catalogs that cannot rename views into place (e.g. Athena/Glue, DuckLake)
         drop any existing relation and create the view under its final name. --#}
    {% if existing_relation is not none %}
      {#-- Dropping a table drops the triggers of the materialized views that read it --#}
      {% do duckdb__mv_prepare_drop(existing_relation, existing_relation ~ " is replaced by a view") %}
      {% set dropped_dependents = drop_relation_for_rebuild(existing_relation) %}
    {% endif %}
    {% call statement('main', auto_begin=adapter.catalog_supports_transactions(target_relation)) -%}
      {{ get_create_view_as_sql(target_relation, sql) }}
    {%- endcall %}
    {% do restore_foreign_key_dependents(dropped_dependents) %}
  {% else %}
    -- build model
    {% call statement('main', auto_begin=adapter.catalog_supports_transactions(target_relation)) -%}
      {{ get_create_view_as_sql(intermediate_relation, sql) }}
    {%- endcall %}

    -- cleanup
    -- move the existing view out of the way
    {% if existing_relation is not none %}
      {% set existing_relation = load_cached_relation(existing_relation) %}
      {% if existing_relation is not none %}
        {#-- DuckDB won't rename a table with triggers --#}
        {% do duckdb__mv_prepare_drop(existing_relation, existing_relation ~ " is replaced by a view") %}
        {#-- Drop indexes before renaming to avoid dependency errors --#}
        {% do drop_indexes_on_relation(existing_relation) %}
        {{ adapter.rename_relation(existing_relation, backup_relation) }}
      {% endif %}
    {% endif %}
    {{ adapter.rename_relation(intermediate_relation, target_relation) }}
  {% endif %}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {{ adapter.commit() }}

  {{ drop_relation_if_exists(backup_relation) }}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
