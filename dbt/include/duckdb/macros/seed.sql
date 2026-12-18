
{% macro duckdb__get_binding_char() %}
  {{ return(adapter.get_binding_char()) }}
{% endmacro %}

{% macro duckdb__get_batch_size() %}
  {{ return(10000) }}
{% endmacro %}

{% macro duckdb__load_csv_rows(model, agate_table) %}
    {% if config.get('fast', true) %}
        {% set seed_file_path = adapter.get_seed_file_path(model) %}
        {% set delimiter = config.get('delimiter', ',') %}
        {#- Columns by name: a table reloaded in place for materialized views may have another column order -#}
        {#- dbt's CSV reader treats empty cells and 'null' as NULL; match it for the usual spellings -#}
        {% set sql %}
          COPY {{ this.render() }} ({{ get_seed_column_quoted_csv(model, agate_table.column_names) }}) FROM '{{ adapter.escape_sql_string(seed_file_path) }}' (FORMAT CSV, HEADER TRUE, DELIMITER '{{ delimiter }}', NULLSTR ['', 'null', 'NULL', 'Null'])
        {% endset %}
        {% do adapter.add_query(sql, auto_begin=adapter.catalog_supports_transactions(this), abridge_sql_log=True) %}
        {{ return(sql) }}
    {% endif %}

    {% set batch_size = get_batch_size() %}
    {% set agate_table = adapter.convert_datetimes_to_strs(agate_table) %}
    {% set cols_sql = get_seed_column_quoted_csv(model, agate_table.column_names) %}
    {% set bindings = [] %}

    {% set statements = [] %}

    {% for chunk in agate_table.rows | batch(batch_size) %}
        {% set bindings = [] %}

        {% for row in chunk %}
            {% do bindings.extend(row) %}
        {% endfor %}

        {% set sql %}
            insert into {{ this.render() }} ({{ cols_sql }}) values
            {% for row in chunk -%}
                ({%- for column in agate_table.column_names -%}
                    {{ get_binding_char() }}
                    {%- if not loop.last%},{%- endif %}
                {%- endfor -%})
                {%- if not loop.last%},{%- endif %}
            {%- endfor %}
        {% endset %}

        {% do adapter.add_query(sql, auto_begin=adapter.catalog_supports_transactions(this), bindings=bindings, abridge_sql_log=True) %}

        {% if loop.index0 == 0 %}
            {% do statements.append(sql) %}
        {% endif %}
    {% endfor %}

    {# Return SQL so we can render it out into the compiled files #}
    {{ return(statements[0]) }}
{% endmacro %}

{% macro duckdb__create_csv_table(model, agate_table) %}
  {#-- dbt's seed only resets an existing *table*; a materialized_view (a table in DuckDB)
       replaced by a seed lands here, so drop it and its triggers first --#}
  {%- set existing = adapter.get_relation(database=this.database, schema=this.schema, identifier=this.identifier) -%}
  {%- if existing is not none and existing.is_materialized_view -%}
    {%- do duckdb__mv_prepare_drop(existing) -%}
    {%- do adapter.drop_relation(existing) -%}
  {%- endif -%}
  {#- dbt's default, with declared column_types passed through duckdb__seed_column_type -#}
  {%- set column_override = model['config'].get('column_types', {}) -%}
  {%- set quote_seed_column = model['config'].get('quote_columns', None) -%}
  {%- set partitioned_by = duckdb__get_partitioned_by(this, false) -%}
  {%- set table_options = duckdb__get_create_table_options(this, false, partitioned_by) -%}

  {% set sql %}
    create table {{ this.render() }} (
        {%- for col_name in agate_table.column_names -%}
            {%- if col_name in column_override -%}
                {%- set type = duckdb__seed_column_type(column_override[col_name]) -%}
            {%- else -%}
                {%- set type = adapter.convert_type(agate_table, loop.index0) -%}
            {%- endif -%}
            {%- set column_name = (col_name | string) -%}
            {{ adapter.quote_seed_column(column_name, quote_seed_column) }} {{ type }} {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
    ){{ ' ' ~ table_options if table_options }}
  {% endset %}

  {% call statement('_', auto_begin=adapter.catalog_supports_transactions(this)) -%}
    {{ sql }}
  {%- endcall %}

  {{ return(sql) }}
{% endmacro %}

{#-- A full refresh drops and recreates the seed table, which would drop the triggers of the
     materialized views that read it. With such triggers, create the new (empty) table beside
     it and reload the existing table in place instead; the rows loaded next fire the
     triggers. --#}
{% macro duckdb__reset_csv_table(model, full_refresh, old_relation, agate_table) %}
  {% if full_refresh and (old_relation.is_table or old_relation.is_materialized_view) and adapter.mv_triggers_may_exist() and duckdb__get_mv_triggers_on(old_relation) %}
    {% set intermediate_relation = make_intermediate_relation(old_relation) %}
    {% do adapter.drop_relation(intermediate_relation) %}
    {%- set column_override = model['config'].get('column_types', {}) -%}
    {%- set quote_seed_column = model['config'].get('quote_columns', None) -%}
    {% call statement('seed_columns', auto_begin=adapter.catalog_supports_transactions(old_relation)) -%}
      create table {{ intermediate_relation.render() }} (
        {%- for col_name in agate_table.column_names -%}
          {#-- Typed as duckdb__create_csv_table types the table it's compared with --#}
          {%- if col_name in column_override -%}
            {%- set type = duckdb__seed_column_type(column_override[col_name]) -%}
          {%- else -%}
            {%- set type = adapter.convert_type(agate_table, loop.index0) -%}
          {%- endif -%}
          {{ adapter.quote_seed_column(col_name | string, quote_seed_column) }} {{ type }}
          {%- if not loop.last -%}, {%- endif -%}
        {%- endfor -%}
      )
    {%- endcall %}
    {% set reloaded_in_place = duckdb__mv_prepare_replace(old_relation, intermediate_relation) %}
    {% do adapter.drop_relation(intermediate_relation) %}
    {% if reloaded_in_place %}
      {{ return("delete from " ~ old_relation.render()) }}
    {% endif %}
  {% elif full_refresh %}
    {% do duckdb__mv_prepare_drop(old_relation) %}
  {% elif old_relation.is_table and adapter.mv_triggers_may_exist() and duckdb__get_mv_triggers_on(old_relation) %}
    {#-- The truncate and load fire the views' refreshes: one transaction, so a failed refresh
         doesn't leave the seed empty (even with disable_transactions) --#}
    {% do duckdb__mv_ensure_transaction(old_relation) %}
  {% endif %}
  {{ return(default__reset_csv_table(model, full_refresh, old_relation, agate_table)) }}
{% endmacro %}
