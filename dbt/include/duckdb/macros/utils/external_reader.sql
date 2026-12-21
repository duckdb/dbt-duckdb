{%- macro build_external_plan(location, config) -%}
  {%- set rendered_options = render_write_options(config) -%}
  {%- set format_override = render(config.get('format')) if config.get('format') else none -%}
  {%- set delimiter_override = render(config.get('delimiter')) if config.get('delimiter') else none -%}
  {{ return(adapter.external_plan(
      location,
      rendered_options,
      format_override=format_override,
      delimiter_override=delimiter_override,
      csv_read_options=config.get('csv_read_options'),
      json_read_options=config.get('json_read_options'),
      parquet_read_options=config.get('parquet_read_options'),
  )) }}
{%- endmacro -%}

{%- macro external_sentinel_filter(column_names) -%}
  {#- The filter that hides the sentinel row of NULLs the external materialization
      writes for a model that returned no rows. -#}
  where false
  {%- for column_name in column_names %} OR "{{ column_name | replace('"', '""') }}" is not NULL
  {%- endfor -%}
{%- endmacro -%}
