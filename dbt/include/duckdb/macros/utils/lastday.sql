{% macro duckdb__last_day(date, datepart) -%}

    {%- set unit = datepart | trim | lower -%}
    {%- if unit in ('quarter', 'quarters') -%}
    -- duckdb dateadd does not support quarter interval.
    cast(
        {{dbt.dateadd('day', '-1',
        dbt.dateadd('month', '3', dbt.date_trunc(unit, date))
        )}}
        as date)
    {%- else -%}
    {{dbt.default_last_day(date, unit)}}
    {%- endif -%}

{%- endmacro %}
