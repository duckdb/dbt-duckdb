{%- macro external_read_format(config, rendered_options) -%}
  {#- The format an external model's files are read back in: the configured
      format, else the one external_write_options picked for the write -#}
  {%- set allowed_formats = ['csv', 'parquet', 'json'] -%}
  {%- set format = config.get('format') -%}
  {%- if format -%}
    {%- set format = format | lower -%}
    {%- if format not in allowed_formats -%}
      {{ exceptions.raise_compiler_error("Invalid format: " ~ format ~ ". Allowed formats are: " ~ allowed_formats | join(', ')) }}
    {%- endif -%}
  {%- else -%}
    {%- set format = rendered_options['format'] | lower -%}
    {%- set format = format if format in allowed_formats else 'parquet' -%}
  {%- endif -%}
  {{ return(format) }}
{%- endmacro -%}

{%- macro external_read_function(read_location, format, config, rendered_options, column_names=none, partition_types=none) -%}
  {#- The read_csv/read_json/read_parquet call that reads an external model's
      files back with the model's read options. DuckDB detects compression from
      a lower-case extension only, so the write compression is passed to the
      CSV and JSON readers. A CSV written without a header is read without one,
      under the model's column names when they are known, since the sniffer would
      otherwise name the columns column0, column1, ... or take the first row as
      the header. The partition columns come from the hive paths, so their types
      are passed as hive_types when they are known: DuckDB would otherwise guess
      them from the path text and read a DECIMAL or BOOLEAN column as VARCHAR. -#}
  {%- if format == 'json' -%}
    {%- set read_options = adapter.normalize_options(config.get('json_read_options', {'auto_detect': True}), 'read option') -%}
    {%- set read_defaults = adapter.external_json_read_defaults(rendered_options, read_options) -%}
    {%- set read_options = dict(read_options, **read_defaults) -%}
  {%- elif format == 'csv' -%}
    {%- set read_options = adapter.normalize_options(config.get('csv_read_options', {'auto_detect': True}), 'read option') -%}
    {%- set read_defaults = adapter.external_csv_read_defaults(rendered_options, read_options) -%}
    {%- set read_options = dict(read_options, **read_defaults) -%}
  {%- else -%}
    {%- set read_options = adapter.normalize_options(config.get('parquet_read_options', {'union_by_name': False}), 'read option') -%}
  {%- endif -%}
  {#- A CSV written with a null string is read back with the same nullstr, which
      the sniffer cannot detect: without it every NULL reads as that string -#}
  {%- if format == 'csv' and 'nullstr' not in read_options -%}
    {%- set null_string = adapter.external_csv_null_string(rendered_options) -%}
    {%- if null_string is not none -%}
      {%- set read_options = dict(read_options, nullstr=adapter.escape_sql_string(null_string)) -%}
    {%- endif -%}
  {%- endif -%}
  {%- if format != 'parquet' and rendered_options.get('compression') and 'compression' not in read_options -%}
    {%- set read_options = dict(read_options, compression=rendered_options['compression']) -%}
  {%- endif -%}
  {%- set hive_types = adapter.external_hive_types(partition_types or {}, read_options) -%}
  {%- set read_names = none -%}
  {%- if format == 'csv' -%}
    {%- set headerless_names = adapter.external_csv_read_names(rendered_options, column_names or []) -%}
    {%- if headerless_names is not none and 'header' not in read_options -%}
      {%- set read_options = dict(read_options, header=false) -%}
      {%- if not ('names' in read_options or 'column_names' in read_options or 'columns' in read_options) -%}
        {%- set read_names = headerless_names -%}
      {%- endif -%}
    {%- endif -%}
  {%- endif -%}
  read_{{ format }}('{{ adapter.escape_sql_string(read_location) }}'
  {%- for key, value in read_options.items() -%}
    , {{ key }}=
    {%- if value is string -%}
      '{{ value }}'
    {%- else -%}
      {{ value }}
    {%- endif -%}
  {%- endfor -%}
  {%- if read_names -%}
    , names=[
    {%- for name in read_names -%}
      '{{ adapter.escape_sql_string(name) }}'{{ ', ' if not loop.last }}
    {%- endfor -%}
    ]
  {%- endif -%}
  {%- if hive_types -%}
    , hive_types={
    {%- for name, type in hive_types.items() -%}
      '{{ adapter.escape_sql_string(name) }}': '{{ adapter.escape_sql_string(type) }}'{{ ', ' if not loop.last }}
    {%- endfor -%}
    }
  {%- endif -%}
  )
{%- endmacro -%}

{%- macro external_sentinel_filter(column_names) -%}
  {#- The filter that hides the sentinel row of NULLs the external materialization
      writes for a model that returned no rows. -#}
  where false
  {%- for column_name in column_names %} OR "{{ column_name | replace('"', '""') }}" is not NULL
  {%- endfor -%}
{%- endmacro -%}
