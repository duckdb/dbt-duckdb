{%- macro register_upstream_external_models() -%}
{% if execute %}
{% set upstream_nodes = {} %}
{% set upstream_schemas = {} %}
{#- An ephemeral model is inlined into the models that ref() it, so its own upstream
    nodes are read by this run too: the loop below appends it to this list -#}
{% set nodes_to_visit = selected_resources | list %}
{% for node in nodes_to_visit %}
  {% if node not in graph['nodes'] %}{% continue %}{% endif %}
  {% for upstream_node in graph['nodes'][node]['depends_on']['nodes'] %}
    {% if upstream_node not in upstream_nodes and upstream_node not in selected_resources %}
      {% do upstream_nodes.update({upstream_node: None}) %}
      {% set upstream = graph['nodes'].get(upstream_node) %}
      {% if upstream and upstream.config.materialized == 'ephemeral' %}
        {% do nodes_to_visit.append(upstream_node) %}
      {% endif %}
      {% if upstream
         and upstream.resource_type in ('model', 'seed')
         and upstream.config.materialized=='external'
      %}
        {%- set upstream_rel = api.Relation.create(
          database=upstream['database'],
          schema=upstream['schema'],
          identifier=upstream['alias']
        ) -%}
        {%- set location = render(upstream.config.get('location', external_location(upstream_rel, upstream.config))) -%}
        {%- set plan = build_external_plan(location, upstream.config) -%}
        {%- set format = plan.format -%}
        {%- set partition_types = {} -%}
        {%- if plan.options.get('partition_by') -%}
          {%- set existing_columns = [] -%}
          {%- set existing_rel = adapter.get_relation(
            database=upstream_rel.database,
            schema=upstream_rel.schema,
            identifier=upstream_rel.identifier,
          ) -%}
          {%- if existing_rel is not none and existing_rel.is_view -%}
            {%- set view_column_rows = run_query(plan.view_columns_sql(existing_rel)).rows -%}
            {%- for row in view_column_rows -%}
              {%- if row[0] and row[1] -%}
                {%- do existing_columns.append((row[0], row[1])) -%}
              {%- endif -%}
            {%- endfor -%}
          {%- endif -%}
          {%- set partition_types = plan.upstream_partition_types(
            upstream.get('columns', {}),
            existing_columns,
          ) -%}
        {%- endif -%}
        {%- set read_function = plan.read_sql(partition_types=partition_types) -%}
        {#- A model that returned no rows left a sentinel row of NULLs in these
            outputs, and its own view hides it. Here only the files can say so:
            they hold one row, and every column of it is NULL. A model whose only
            row is all NULLs writes the same files, so it reads as empty as well. -#}
        {%- set sentinel_filter = '' -%}
        {%- set is_partitioned = plan.is_partitioned -%}
        {%- if format != 'parquet' or is_partitioned -%}
          {%- set column_names = run_query('describe select * from ' ~ read_function).columns[0].values() -%}
          {%- set null_columns = [] -%}
          {%- for column_name in column_names -%}
            {%- do null_columns.append('"' ~ (column_name | replace('"', '""')) ~ '" is null') -%}
          {%- endfor -%}
          {%- set row_counts_query -%}
            select count(*), count_if({{ null_columns | join(' and ') }})
            from (select * from {{ read_function }} limit 2)
          {%- endset -%}
          {%- set row_counts = run_query(row_counts_query)[0] -%}
          {%- if row_counts[0] == 1 and row_counts[1] == 1 -%}
            {%- set sentinel_filter = external_sentinel_filter(column_names) -%}
          {%- endif -%}
        {%- endif -%}
        {% if (upstream_rel.database, upstream_rel.schema) not in upstream_schemas %}
          {% call statement('main', language='sql') -%}
            create schema if not exists {{ upstream_rel.without_identifier() }}
          {%- endcall %}
          {% do upstream_schemas.update({(upstream_rel.database, upstream_rel.schema): None}) %}
        {% endif %}
        {% call statement('main', language='sql') -%}
          create or replace view {{ upstream_rel }} as (
            select * from {{ read_function }}
            {{ sentinel_filter }}
          );
        {%- endcall %}
        {#- A DuckDB transaction can write to only one attached database, and the next
            upstream model may be in another one -#}
        {% do adapter.commit() %}
      {%- endif %}
    {% endif %}
  {% endfor %}
{% endfor %}
{% endif %}
{%- endmacro -%}
