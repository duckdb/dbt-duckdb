{% materialization external, adapter="duckdb", supported_languages=['sql', 'python'] %}

  {%- set location = render(config.get('location', default=external_location(this, config))) -%})
  {%- set rendered_options = render_write_options(config) -%}
  {%- set write_options = adapter.external_write_options(location, rendered_options) -%}

  {%- set format = external_read_format(config, rendered_options) -%}
  {%- set read_location = adapter.external_read_location(location, rendered_options) -%}
  {#- partitioned and per-thread outputs are read back through a glob, which needs at least one file;
      any other output is read from the location itself -#}
  {%- set is_partitioned = read_location != location -%}

  -- set language - python or sql
  {%- set language = model['language'] -%}

  {%- set target_relation = this.incorporate(type='view') %}

  -- Continue as normal materialization
  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set temp_relation =  make_intermediate_relation(this.incorporate(type='table'), suffix='__dbt_tmp') -%}
  {%- set intermediate_relation =  make_intermediate_relation(target_relation, suffix='__dbt_int') -%}
  -- the intermediate_relation should not already exist in the database; get_relation
  -- will return None in that case. Otherwise, we get a relation that we can drop
  -- later, before we try to use this name for the current operation
  {%- set preexisting_temp_relation = load_cached_relation(temp_relation) -%}
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  /*
      See ../view/view.sql for more information about this relation.
  */
  {%- set backup_relation_type = 'table' if existing_relation is none else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  -- as above, the backup_relation should not already exist
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  -- grab current tables grants config for comparision later on
  {% set grant_config = config.get('grants') %}

  -- drop the temp relations if they exist already in the database
  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_temp_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  -- build model
  {% call statement('create_table', language=language) -%}
    {{- create_table_as(False, temp_relation, compiled_code, language, table_options='') }}
  {%- endcall %}

  -- Empty, non-partitioned Parquet files retain their schema, so write them as-is.
  -- Other formats and partitioned datasets need a sentinel row so DuckDB can
  -- recover the source columns when the file-backed view is created.
  {%- set temp_columns = [] -%}
  {%- set wrote_sentinel = false -%}
  {% if format != 'parquet' or is_partitioned %}
    {%- set temp_columns = get_columns_in_relation(temp_relation) -%}
    {%- set count_query -%}
      select count(*) as row_count from {{ temp_relation }}
    {%- endset -%}
    {%- set wrote_sentinel = run_query(count_query)[0][0] == 0 -%}

    {% if wrote_sentinel %}
      {% call statement('main', language='sql') -%}
        insert into {{ temp_relation }} values (
          {%- for col in temp_columns -%}
          NULL,
          {%- endfor -%}
        )
      {%- endcall %}
    {% endif %}
  {% endif %}

  -- write a temp relation into file
  {#- A plugin gets the columns of the files this run wrote, which the COPY reports: the view
      of a model read back through a glob has the columns of the first file the glob returns.
      Only a Parquet file carries its schema, so CSV and JSON models are left as they are. -#}
  {%- set plugin_name = config.get('plugin') -%}
  {%- set glue_register = config.get('glue_register', default=false) -%}
  {%- set stores_relation = plugin_name is not none or glue_register is true -%}
  {%- set written_file = none -%}
  {% if stores_relation and is_partitioned and format == 'parquet' %}
    {% if 'return_files' not in rendered_options and 'return_stats' not in rendered_options %}
      {%- set write_options = write_options ~ ', return_files true' -%}
    {% endif %}
    {{ write_to_file(temp_relation, location, write_options, fetch_result=true) }}
    {%- set written_file = adapter.external_written_file(load_result('write_to_file').table) -%}
  {% else %}
    {{ write_to_file(temp_relation, location, write_options) }}
  {% endif %}

-- create a view on top of the location
  {% call statement('main', language='sql') -%}
    create or replace view {{ intermediate_relation }} as (
      select * from {{ external_read_function(read_location, format, config, rendered_options, temp_columns | map(attribute='column') | list, adapter.external_partition_types(rendered_options, temp_columns)) }}
      -- drop the sentinel row written for an empty relation
      {% if wrote_sentinel %}
        {{ external_sentinel_filter(temp_columns | map(attribute='column') | list) }}
      {% endif %}
    );
  {%- endcall %}

  -- cleanup
  {% if existing_relation is not none %}
      {#-- DuckDB won't rename a table with triggers --#}
      {% do duckdb__mv_prepare_drop(existing_relation, existing_relation ~ " is replaced by an external model") %}
      {{ adapter.rename_relation(existing_relation, backup_relation) }}
  {% endif %}

  {{ adapter.rename_relation(intermediate_relation, target_relation) }}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}

  {% do persist_docs(target_relation, model) %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  -- finally, drop the existing/backup relation after the commit
  {{ drop_relation_if_exists(backup_relation) }}
  {{ drop_relation_if_exists(temp_relation) }}

  -- register table into glue
  {%- set partition_columns = config.get('partition_columns', []) -%}
  {% if stores_relation %}
    {% if glue_register %}
      {# legacy hack to set the glue database name, deprecate this #}
      {%- set plugin_name = 'glue|' ~ config.get('glue_database', 'default') -%}
    {% endif %}
    {% if written_file %}
      {%- set written_columns = external_written_columns(external_read_function(written_file, format, config, rendered_options, temp_columns | map(attribute='column') | list)) -%}
      {%- set column_list = adapter.external_store_columns(adapter.get_columns_in_relation(target_relation), written_columns, rendered_options) -%}
      {% do store_relation(plugin_name, target_relation, location, format, config, wrote_sentinel=wrote_sentinel, column_list=column_list) %}
    {% else %}
      {% do store_relation(plugin_name, target_relation, location, format, config, wrote_sentinel=wrote_sentinel) %}
    {% endif %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
