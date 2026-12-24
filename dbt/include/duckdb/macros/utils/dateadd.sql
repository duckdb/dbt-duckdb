{% macro duckdb__dateadd(datepart, interval, from_date_or_timestamp) %}

    {#
      Support both literal and expression intervals (e.g., column references)
      by multiplying an INTERVAL by the value. This avoids DuckDB parser issues
      with "interval (<expr>) <unit>" and works across versions.

      Also map unsupported units:
      - quarter => 3 months
      - week    => 7 days (DuckDB supports WEEK as a literal, but keep it explicit)

      DuckDB cannot add an INTERVAL to a bare string literal such as '2021-08-12' (the
      example in the dbt documentation). Such a literal is cast to a timestamp. Anything
      else, including a timestamp with a time zone, is passed through unchanged.
    #}

    {%- set unit = datepart | trim | lower -%}
    {%- if modules.re.match("^\\s*'[^']*'\\s*$", from_date_or_timestamp | string) -%}
        {%- set from_date_or_timestamp = "cast(" ~ from_date_or_timestamp ~ " as timestamp)" -%}
    {%- endif -%}
    {%- if unit in ('quarter', 'quarters') -%}
        (({{ from_date_or_timestamp }}) + (cast({{ interval }} as bigint) * 3) * interval 1 month)
    {%- elif unit in ('week', 'weeks') -%}
        (({{ from_date_or_timestamp }}) + (cast({{ interval }} as bigint) * 7) * interval 1 day)
    {%- else -%}
        (({{ from_date_or_timestamp }}) + cast({{ interval }} as bigint) * interval 1 {{ unit }})
    {%- endif -%}

{% endmacro %}
