{#- DuckDB's TRY_CAST returns NULL when the cast fails, which is what safe_cast promises
    on databases that support it; dbt's default falls back to a plain cast, which raises -#}
{% macro duckdb__safe_cast(field, type) -%}
    try_cast({{ field }} as {{ type }})
{%- endmacro %}
