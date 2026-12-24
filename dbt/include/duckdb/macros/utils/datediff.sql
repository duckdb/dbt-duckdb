{% macro duckdb__datediff(first_date, second_date, datepart) -%}
    {%- set unit = datepart | trim | lower -%}
    {#- DuckDB's date_diff has weeks that start on Monday for all of these names -#}
    {% if unit in ('week', 'weeks', 'w', 'weekofyear', 'yearweek') %}
        {#- Weeks start on Sunday: move both dates back to the Sunday that starts their week,
            then count the weeks between those Sundays. This gives the same answer going
            forward and backward, e.g. Wednesday to the Wednesday before is -1 week -#}
        (date_diff('day',
            ({{ first_date }})::timestamp::date - date_part('dow', ({{ first_date }})::timestamp)::integer,
            ({{ second_date }})::timestamp::date - date_part('dow', ({{ second_date }})::timestamp)::integer
        ) // 7)
    {% else %}
        (date_diff('{{ unit }}', ({{ first_date }})::timestamp, ({{ second_date }})::timestamp))
    {% endif %}
{%- endmacro %}
