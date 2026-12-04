{% macro duckdb__alter_relation_add_remove_columns(relation, add_columns, remove_columns) %}

  {% if add_columns %}
    {% for column in add_columns %}
      {% set sql -%}
         alter {{ relation.type }} {{ relation }} add column
           {{ api.Relation.create(identifier=column.name) }} {{ column.data_type }}
      {%- endset -%}
      {% do run_query(sql) %}
    {% endfor %}
  {% endif %}

  {% if remove_columns %}
    {% for column in remove_columns %}
      {% set sql -%}
        alter {{ relation.type }} {{ relation }} drop column
          {{ api.Relation.create(identifier=column.name) }}
      {%- endset -%}
      {% do run_query(sql) %}
    {% endfor %}
  {% endif %}

{% endmacro %}

{% macro duckdb__alter_column_type(relation, column_name, new_column_type) -%}
  {#-- The default implementation adds a column, copies the data into it, drops the
       old column and renames the new one. DuckDB cannot commit a transaction that
       both updates a table's rows and alters its schema ("Attempting to modify table
       ... but another transaction has altered this table"), so change the type in a
       single ALTER instead, which DuckDB casts in place. --#}
  {% call statement('alter_column_type') %}
    alter table {{ relation.render() }} alter column {{ adapter.quote(column_name) }} type {{ new_column_type }}
  {% endcall %}
{%- endmacro %}

{% macro duckdb__sync_column_schemas(on_schema_change, target_relation, schema_changes_dict) -%}
  {#-- DuckDB's own catalogs do not drop or retype a column on a table that has an index,
       so rebuild the indexes around such a sync; attached ones like Postgres need no rebuild.
       An index on the altered column still fails until duckdb/duckdb#24086 is fixed. --#}
  {%- set rebuild_indexes = on_schema_change == 'sync_all_columns'
        and (schema_changes_dict['target_not_in_source'] or schema_changes_dict['new_target_types'])
        and adapter.catalog_supports_foreign_keys(target_relation.database) -%}
  {#-- DuckDB can't drop or retype a column of a table that has triggers, and the dependent
       materialized views' refresh SQL may no longer bind afterwards, so detach them. --#}
  {% if on_schema_change == 'sync_all_columns'
        and (schema_changes_dict['target_not_in_source'] or schema_changes_dict['new_target_types']) %}
    {% set mv_triggers = duckdb__get_mv_triggers_on(target_relation) %}
    {% if mv_triggers %}
      {% do duckdb__mv_detach(target_relation, mv_triggers, target_relation ~ " is dropping or changing the type of columns (on_schema_change='sync_all_columns')") %}
    {% endif %}
  {% endif %}
  {% if rebuild_indexes %}
    {% do drop_indexes_on_relation(target_relation) %}
  {% endif %}
  {% do default__sync_column_schemas(on_schema_change, target_relation, schema_changes_dict) %}
  {% if rebuild_indexes %}
    {% do create_indexes(target_relation) %}
  {% endif %}
{%- endmacro %}
