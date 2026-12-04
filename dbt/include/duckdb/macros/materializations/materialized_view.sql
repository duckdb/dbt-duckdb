{#--
  materialized_view: a table that DuckDB keeps current with statement-level triggers.

  dbt builds the table from the model SQL, then creates AFTER INSERT / UPDATE / DELETE
  ... FOR EACH STATEMENT triggers on every upstream base table (refs and sources,
  resolved through ephemeral models). The triggers refresh the table inside the
  transaction of the write that fired them.

  Requires DuckDB >= 2.0 (CREATE TRIGGER).

  Config:
    refresh:           how much a write recomputes.
                       'full' (default) recomputes the whole model.
                       'keyed' recomputes only the `refresh_key` values the write touched.
    refresh_key:       column name or list of column names. Must be unique in the model
                       output. Required for 'keyed'. Optional for 'full' with 'merge', where
                       it lets the refresh update changed rows instead of replacing every row.
    refresh_key_upstreams:
                       for 'keyed': the upstreams (model, seed or snapshot names, or
                       'source_name.table_name') whose rows map onto the view's rows by
                       refresh_key. The others get full-refresh triggers. When unset, every
                       upstream that has all the refresh_key columns counts, which is wrong
                       if a same-named column means something else there.
    refresh_strategy:  how the recomputed rows are applied.
                       'merge': one MERGE trigger per event.
                       'delete+insert': two triggers per event, a DELETE then an INSERT.
                       Defaults to 'merge' on DuckDB >= 2.1 and 'delete+insert' before:
                       DuckDB 2.0.x fails every write to a table that carries two MERGE
                       triggers for the same event, i.e. two merge views on one upstream.

  Trigger names are dbt_mv:<mv schema>:<mv identifier>:<event>:<op>, where op is `merge`,
  or `1_delete` and `2_insert` (DuckDB fires same-event triggers in name order), and
  '%' and ':' in the schema and identifier are percent-encoded so the name parses back
  unambiguously. DuckDB scopes trigger names to their table, so every upstream of one
  view carries the same names, and dbt finds them again through duckdb_triggers().
--#}

{% materialization materialized_view, adapter="duckdb", supported_languages=['sql'] %}

  {% do adapter.require_triggers("The materialized_view materialization") %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set intermediate_relation = make_intermediate_relation(target_relation) -%}
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  {%- set backup_relation_type = 'table' if existing_relation is none else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  {% set grant_config = config.get('grants') %}

  {%- set refresh = duckdb__mv_refresh_mode() -%}
  {%- set refresh_key = duckdb__mv_refresh_key(refresh) -%}
  {%- set refresh_strategy = duckdb__mv_refresh_strategy() -%}
  {%- set upstream_info = duckdb__mv_upstream_relations(model, target_relation) -%}
  {%- set upstreams = upstream_info['relations'] -%}
  {%- set keyed_upstreams = duckdb__mv_keyed_upstreams(target_relation, upstream_info, refresh, refresh_key) -%}
  {#-- The model SQL is embedded in parentheses in the trigger bodies --#}
  {%- set mv_sql = duckdb__mv_strip_sql(compiled_code) -%}

  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {#-- The old triggers write into the table we are about to rename, which DuckDB refuses
       while they exist, and an upstream (or the strategy) may have changed since the last
       build. --#}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(target_relation)) %}
  {% do duckdb__mv_check_merge_conflicts(target_relation, upstreams, refresh_strategy) %}

  {% call statement('main') -%}
    {{- create_table_as(False, intermediate_relation, mv_sql) }}
  {%- endcall %}

  {% if existing_relation is not none %}
    {% do drop_indexes_on_relation(existing_relation) %}
    {{ adapter.rename_relation(existing_relation, backup_relation) }}
  {% endif %}
  {{ adapter.rename_relation(intermediate_relation, target_relation) }}

  {% do create_indexes(target_relation) %}

  {%- set columns = adapter.get_columns_in_relation(target_relation) -%}
  {% do duckdb__mv_validate_refresh_key(target_relation, columns, refresh_key) %}

  {% for upstream in upstreams %}
    {%- set keyed = upstream.render() in keyed_upstreams -%}
    {% for event in duckdb__mv_trigger_events() %}
      {% for op in duckdb__mv_trigger_ops(refresh_strategy) %}
        {% call statement('create_trigger_' ~ event ~ '_' ~ op) -%}
          {{ duckdb__mv_create_trigger_sql(target_relation, upstream, event, op, mv_sql, columns, refresh_key, keyed) }}
        {%- endcall %}
      {% endfor %}
    {% endfor %}
  {% endfor %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}
  {% do persist_docs(target_relation, model) %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  {{ drop_relation_if_exists(backup_relation) }}

  {% do duckdb__mv_check_merge_conflicts(target_relation, upstreams, refresh_strategy, after_commit=true) %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}
{% endmaterialization %}


{#-- ---------------------------------------------------------------------------------
     Config
--------------------------------------------------------------------------------- --#}

{% macro duckdb__mv_refresh_mode() %}
  {%- set refresh = (config.get('refresh') or 'full') | lower -%}
  {% if refresh not in ['full', 'keyed'] %}
    {% do exceptions.raise_compiler_error("materialized_view: refresh must be 'full' or 'keyed', got '" ~ refresh ~ "'") %}
  {% endif %}
  {{ return(refresh) }}
{% endmacro %}

{% macro duckdb__mv_refresh_strategy() %}
  {%- set default = 'merge' if adapter.supports_multiple_merge_triggers() else 'delete+insert' -%}
  {%- set strategy = (config.get('refresh_strategy') or default) | lower -%}
  {% if strategy not in ['merge', 'delete+insert'] %}
    {% do exceptions.raise_compiler_error("materialized_view: refresh_strategy must be 'merge' or 'delete+insert', got '" ~ strategy ~ "'") %}
  {% endif %}
  {{ return(strategy) }}
{% endmacro %}

{#-- DuckDB 2.0.x fails every write to a table with two MERGE triggers for the same event.
     The second merge view on an upstream is always where that starts, so refuse to build it.
     Called twice:
       - Inside the build transaction, before anything is built. It checks the committed
         triggers, then claims each upstream in adapter.claim_mv_merge_upstream, so that of
         the views built concurrently by one dbt run (which can't see each other's
         uncommitted triggers), the first keeps the upstream and the others fail cleanly.
       - After the commit, as a backstop for views built at the same time by separate dbt
         processes. A view that finds a conflict there removes its own triggers before
         failing; whichever view commits last always sees the other, so two merge views
         never both stay attached. --#}
{% macro duckdb__mv_check_merge_conflicts(mv_relation, upstreams, refresh_strategy, after_commit=false) %}
  {% if refresh_strategy != 'merge' or adapter.supports_multiple_merge_triggers() %}
    {{ return(none) }}
  {% endif %}
  {% for upstream in upstreams %}
    {% set others = [] %}
    {% for t in duckdb__get_mv_triggers_on(upstream) if t['op'] == 'merge' and t['prefix'] != duckdb__mv_trigger_prefix(mv_relation) %}
      {% do others.append(t['mv_name']) %}
    {% endfor %}
    {% set in_this_run = false %}
    {% if not others and not after_commit %}
      {% set holder = adapter.claim_mv_merge_upstream(upstream.render(), mv_relation.render()) %}
      {% if holder %}
        {% do others.append(holder) %}
        {% set in_this_run = true %}
      {% endif %}
    {% endif %}
    {% if others %}
      {% set message = "materialized_view " ~ mv_relation ~ ": refresh_strategy='merge' can't share upstream " ~ upstream ~ " with the merge materialized view(s) " ~ (others | unique | sort | join(', ')) ~ " on DuckDB " ~ adapter.duckdb_version ~ ". DuckDB before 2.1 fails every write to a table with two MERGE triggers for the same event. Use refresh_strategy='delete+insert' (the default on this version) for this view." %}
      {% if after_commit %}
        {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(mv_relation)) %}
        {% do adapter.commit() %}
        {% set message = message ~ " (Another view was built at the same time by a separate dbt process, so dbt removed this view's triggers again: its table keeps its rows but doesn't update.)" %}
      {% elif in_this_run %}
        {% set message = message ~ " (That view is being built by this dbt run.)" %}
      {% endif %}
      {% do exceptions.raise_compiler_error(message) %}
    {% endif %}
  {% endfor %}
{% endmacro %}

{% macro duckdb__mv_refresh_key(refresh) %}
  {%- set raw = config.get('refresh_key') -%}
  {%- if raw is none or raw == [] or raw == '' -%}
    {%- set keys = [] -%}
  {%- elif raw is string -%}
    {%- set keys = [raw] -%}
  {%- else -%}
    {%- set keys = raw | list -%}
  {%- endif -%}
  {% if refresh == 'keyed' and keys | length == 0 %}
    {% do exceptions.raise_compiler_error("materialized_view: refresh='keyed' needs refresh_key, the column(s) that identify a row of the model") %}
  {% endif %}
  {{ return(keys) }}
{% endmacro %}

{% macro duckdb__mv_validate_refresh_key(relation, columns, refresh_key) %}
  {%- set names = columns | map(attribute='name') | map('lower') | list -%}
  {% for key in refresh_key %}
    {% if key | lower not in names %}
      {% do exceptions.raise_compiler_error("materialized_view " ~ relation ~ ": refresh_key column '" ~ key ~ "' is not in the model's output") %}
    {% endif %}
  {% endfor %}
  {% if refresh_key %}
    {#-- A refresh MERGE that matches one row against two fails, and the failure would abort
         the upstream write that fired it, so refuse a non-unique key at build time. --#}
    {% set quoted = [] %}
    {% for key in refresh_key %}{% do quoted.append(adapter.quote(key)) %}{% endfor %}
    {% call statement('check_refresh_key', fetch_result=True) %}
      select count(*) from (
        select 1 from {{ relation }} group by {{ quoted | join(', ') }} having count(*) > 1
      )
    {% endcall %}
    {% if load_result('check_refresh_key').table.rows[0][0] > 0 %}
      {% do exceptions.raise_compiler_error("materialized_view " ~ relation ~ ": refresh_key (" ~ refresh_key | join(', ') ~ ") is not unique in the model's output") %}
    {% endif %}
  {% endif %}
{% endmacro %}


{#-- Drop a trailing ';' (and any comments or blank lines after it), which would end the
     statement inside the parentheses the SQL is embedded in. --#}
{% macro duckdb__mv_strip_sql(sql) %}
  {{ return(modules.re.sub('(;(\\s|--[^\\n]*)*)+$', '', sql | trim) | trim) }}
{% endmacro %}

{#-- The rendered upstream relations that get keyed triggers. --#}
{% macro duckdb__mv_keyed_upstreams(mv_relation, upstream_info, refresh, refresh_key) %}
  {% if refresh != 'keyed' %}{{ return([]) }}{% endif %}
  {% set chosen = config.get('refresh_key_upstreams') %}
  {% set keyed = [] %}
  {% if chosen is none %}
    {% for upstream in upstream_info['relations'] %}
      {% if duckdb__mv_relation_has_columns(upstream, refresh_key) %}
        {% do keyed.append(upstream.render()) %}
      {% else %}
        {{ log("materialized_view " ~ mv_relation ~ ": upstream " ~ upstream ~ " lacks refresh_key column(s) " ~ refresh_key | join(', ') ~ ", so writes to it trigger a full refresh", info=True) }}
      {% endif %}
    {% endfor %}
    {% if keyed %}
      {{ log("materialized_view " ~ mv_relation ~ ": treating " ~ keyed | join(', ') ~ " as keyed by " ~ refresh_key | join(', ') ~ " because they have those columns; set refresh_key_upstreams to choose", info=True) }}
    {% endif %}
    {{ return(keyed) }}
  {% endif %}

  {% set names = [chosen] if chosen is string else chosen | list %}
  {% for name in names %}
    {% set matches = [] %}
    {% for upstream in upstream_info['relations'] %}
      {% if name | lower in upstream_info['names'][upstream.render()] %}{% do matches.append(upstream) %}{% endif %}
    {% endfor %}
    {% if not matches %}
      {% set known = [] %}
      {% for upstream in upstream_info['relations'] %}{% do known.extend(upstream_info['names'][upstream.render()]) %}{% endfor %}
      {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ ": refresh_key_upstreams names '" ~ name ~ "', which isn't one of its upstreams (" ~ known | unique | sort | join(', ') ~ ")") %}
    {% endif %}
    {% for upstream in matches %}
      {% if not duckdb__mv_relation_has_columns(upstream, refresh_key) %}
        {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ ": refresh_key_upstreams names '" ~ name ~ "', but " ~ upstream ~ " doesn't have the refresh_key column(s) " ~ refresh_key | join(', ')) %}
      {% endif %}
      {% if upstream.render() not in keyed %}{% do keyed.append(upstream.render()) %}{% endif %}
    {% endfor %}
  {% endfor %}
  {{ return(keyed) }}
{% endmacro %}


{#-- ---------------------------------------------------------------------------------
     Upstream discovery
--------------------------------------------------------------------------------- --#}

{% macro duckdb__mv_upstream_relations(model, mv_relation) %}
  {% set state = {'relations': [], 'rendered': [], 'seen': [], 'names': {}} %}
  {% do duckdb__mv_collect_upstreams(model.depends_on.nodes, mv_relation, state) %}
  {% if state['relations'] | length == 0 %}
    {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " has no upstream ref() or source() tables, so there is nothing to trigger a refresh") %}
  {% endif %}
  {{ return({'relations': state['relations'], 'names': state['names']}) }}
{% endmacro %}

{% macro duckdb__mv_collect_upstreams(unique_ids, mv_relation, state) %}
  {% for uid in unique_ids %}
    {% if uid not in state['seen'] %}
      {% do state['seen'].append(uid) %}
      {% set node = graph.sources.get(uid) or graph.nodes.get(uid) %}
      {% if node %}
        {% set label = node.resource_type ~ " '" ~ node.name ~ "'" %}
        {% set materialized = node.config.materialized if node.resource_type == 'model' else none %}
        {% if materialized == 'ephemeral' %}
          {% do duckdb__mv_collect_upstreams(node.depends_on.nodes, mv_relation, state) %}
        {% elif materialized == 'materialized_view' %}
          {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which is also a materialized_view. Chaining isn't supported (among other things, DuckDB rejects a trigger that MERGEs into a table that has triggers of its own).") %}
        {% else %}
          {% set identifier = node.identifier if node.resource_type == 'source' else (node.alias or node.name) %}
          {% if (node.database or '') | lower != (mv_relation.database or '') | lower %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ " in database '" ~ node.database ~ "', but DuckDB triggers can't reach across databases. Move it into '" ~ mv_relation.database ~ "' or use a table materialization.") %}
          {% endif %}
          {% set relation = adapter.get_relation(database=node.database, schema=node.schema, identifier=identifier) %}
          {% if relation is none %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which isn't a table in database '" ~ node.database ~ "'. Triggers can only watch tables (not files, external locations or other catalogs). Build it first, or use a table materialization.") %}
          {% elif not relation.is_table %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which is a " ~ relation.type ~ ". DuckDB triggers only fire on tables; materialize it as a table or incremental model, or use a table materialization here.") %}
          {% endif %}
          {% if relation.render() not in state['rendered'] %}
            {% do state['rendered'].append(relation.render()) %}
            {% do state['relations'].append(relation) %}
            {% do state['names'].update({relation.render(): []}) %}
          {% endif %}
          {#-- Names refresh_key_upstreams can use for this upstream --#}
          {% set names = state['names'][relation.render()] %}
          {% if node.resource_type == 'source' %}
            {% do names.extend([(node.source_name ~ '.' ~ node.name) | lower, identifier | lower]) %}
          {% else %}
            {% do names.extend([node.name | lower, identifier | lower]) %}
          {% endif %}
        {% endif %}
      {% endif %}
    {% endif %}
  {% endfor %}
{% endmacro %}

{% macro duckdb__mv_relation_has_columns(relation, column_names) %}
  {%- set names = adapter.get_columns_in_relation(relation) | map(attribute='name') | map('lower') | list -%}
  {% for c in column_names %}
    {% if c | lower not in names %}{{ return(false) }}{% endif %}
  {% endfor %}
  {{ return(true) }}
{% endmacro %}


{#-- ---------------------------------------------------------------------------------
     Refresh SQL
--------------------------------------------------------------------------------- --#}

{% macro duckdb__mv_trigger_events() %}
  {{ return(['insert', 'update', 'delete']) }}
{% endmacro %}

{% macro duckdb__mv_trigger_ops(refresh_strategy) %}
  {{ return(['merge'] if refresh_strategy == 'merge' else ['1_delete', '2_insert']) }}
{% endmacro %}

{% macro duckdb__mv_encode_name_part(part) %}
  {{ return(part | replace('%', '%25') | replace(':', '%3A')) }}
{% endmacro %}

{% macro duckdb__mv_decode_name_part(part) %}
  {{ return(part | replace('%3A', ':') | replace('%25', '%')) }}
{% endmacro %}

{#-- 'dbt_mv:<schema>:<identifier>:'. The encoded parts hold no ':', so the prefix of one view
     is never a prefix of another's. --#}
{% macro duckdb__mv_trigger_prefix(mv_relation) %}
  {{ return('dbt_mv:' ~ duckdb__mv_encode_name_part(mv_relation.schema) ~ ':' ~ duckdb__mv_encode_name_part(mv_relation.identifier) ~ ':') }}
{% endmacro %}

{% macro duckdb__mv_trigger_name(mv_relation, event, op) %}
  {{ return(duckdb__mv_trigger_prefix(mv_relation) ~ event ~ ':' ~ op) }}
{% endmacro %}

{% macro duckdb__mv_create_trigger_sql(mv_relation, upstream, event, op, sql, columns, refresh_key, keyed) -%}
  {%- if keyed -%}
    {%- if event == 'insert' -%}
      {%- set referencing = 'referencing new table as __dbt_new' -%}
      {%- set sources = ['__dbt_new'] -%}
    {%- elif event == 'delete' -%}
      {%- set referencing = 'referencing old table as __dbt_old' -%}
      {%- set sources = ['__dbt_old'] -%}
    {%- else -%}
      {%- set referencing = 'referencing old table as __dbt_old new table as __dbt_new' -%}
      {%- set sources = ['__dbt_old', '__dbt_new'] -%}
    {%- endif -%}
  {%- else -%}
    {%- set referencing = '' -%}
    {%- set sources = [] -%}
  {%- endif -%}
  {%- if op == 'merge' and keyed -%}
    {%- set body = duckdb__mv_keyed_refresh_sql(mv_relation, sql, columns, refresh_key, sources) -%}
  {%- elif op == 'merge' -%}
    {%- set body = duckdb__mv_full_refresh_sql(mv_relation, sql, columns, refresh_key) -%}
  {%- elif op == '1_delete' -%}
    {%- set body = duckdb__mv_delete_sql(mv_relation, refresh_key if keyed else [], sources) -%}
  {%- else -%}
    {%- set body = duckdb__mv_insert_sql(mv_relation, sql, columns, refresh_key if keyed else [], sources) -%}
  {%- endif -%}
create trigger {{ adapter.quote(duckdb__mv_trigger_name(mv_relation, event, op)) }}
after {{ event }} on {{ upstream.render() }} {{ referencing }}
for each statement
{{ body }}
{%- endmacro %}

{#-- The distinct refresh_key values in the trigger's transition table(s). --#}
{% macro duckdb__mv_touched_keys_sql(quoted_keys, sources) -%}
  {% for source in sources %}select {{ quoted_keys | join(', ') }} from {{ source }}{% if not loop.last %} union {% endif %}{% endfor %}
{%- endmacro %}

{#-- delete+insert, step 1 (fired first: '1_delete' sorts before '2_insert'): delete every
     row (full) or the rows of the touched keys (keyed). --#}
{% macro duckdb__mv_delete_sql(mv_relation, keys, sources) -%}
  {%- set quoted_keys = [] -%}
  {%- for key in keys -%}{%- do quoted_keys.append(adapter.quote(key)) -%}{%- endfor -%}
delete from {{ mv_relation.render() }} as __dbt_mv
{%- if keys %}
where exists (
  select 1 from ({{ duckdb__mv_touched_keys_sql(quoted_keys, sources) }}) as __dbt_keys
  where {% for k in quoted_keys %}__dbt_keys.{{ k }} is not distinct from __dbt_mv.{{ k }}{% if not loop.last %} and {% endif %}{% endfor %}
)
{%- endif %}
{%- endmacro %}

{#-- delete+insert, step 2: insert the recomputed model, or its rows for the touched keys. --#}
{% macro duckdb__mv_insert_sql(mv_relation, sql, columns, keys, sources) -%}
  {%- set quoted_keys = [] -%}
  {%- for key in keys -%}{%- do quoted_keys.append(adapter.quote(key)) -%}{%- endfor -%}
  {%- set all_cols = [] -%}
  {%- for c in columns -%}{%- do all_cols.append(adapter.quote(c.name)) -%}{%- endfor -%}
insert into {{ mv_relation.render() }} ({{ all_cols | join(', ') }})
select {% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
from (
{{ sql }}
) as __dbt_src
{%- if keys %}
where exists (
  select 1 from ({{ duckdb__mv_touched_keys_sql(quoted_keys, sources) }}) as __dbt_keys
  where {% for k in quoted_keys %}__dbt_keys.{{ k }} is not distinct from __dbt_src.{{ k }}{% if not loop.last %} and {% endif %}{% endfor %}
)
{%- endif %}
{%- endmacro %}

{#-- Recompute the whole model. Without a key, every row is replaced (ON FALSE), which is
     the only one-statement replace that keeps duplicate rows right. --#}
{% macro duckdb__mv_full_refresh_sql(mv_relation, sql, columns, refresh_key) -%}
  {%- set keys = refresh_key | map('lower') | list -%}
  {%- set value_cols = [] -%}
  {%- for c in columns if c.name | lower not in keys -%}{%- do value_cols.append(adapter.quote(c.name)) -%}{%- endfor -%}
  {%- set all_cols = [] -%}
  {%- for c in columns -%}{%- do all_cols.append(adapter.quote(c.name)) -%}{%- endfor -%}
merge into {{ mv_relation.render() }} as __dbt_mv
using (
{{ sql }}
) as __dbt_src
{% if refresh_key -%}
on {% for key in refresh_key %}__dbt_mv.{{ adapter.quote(key) }} is not distinct from __dbt_src.{{ adapter.quote(key) }}{% if not loop.last %} and {% endif %}{% endfor %}
{% if value_cols -%}
when matched and ({% for c in value_cols %}__dbt_mv.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}) is distinct from ({% for c in value_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
  then update set {% for c in value_cols %}{{ c }} = __dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
{% endif -%}
{%- else -%}
on false
{% endif -%}
when not matched then insert ({{ all_cols | join(', ') }}) values ({% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
when not matched by source then delete
{%- endmacro %}

{#-- Recompute only the refresh_key values present in the trigger's transition table(s).
     A key whose recomputed group vanished (no row comes back) is deleted. --#}
{% macro duckdb__mv_keyed_refresh_sql(mv_relation, sql, columns, refresh_key, sources) -%}
  {%- set keys = refresh_key | map('lower') | list -%}
  {%- set quoted_keys = [] -%}
  {%- for key in refresh_key -%}{%- do quoted_keys.append(adapter.quote(key)) -%}{%- endfor -%}
  {%- set value_cols = [] -%}
  {%- for c in columns if c.name | lower not in keys -%}{%- do value_cols.append(adapter.quote(c.name)) -%}{%- endfor -%}
  {%- set all_cols = [] -%}
  {%- for c in columns -%}{%- do all_cols.append(adapter.quote(c.name)) -%}{%- endfor -%}
merge into {{ mv_relation.render() }} as __dbt_mv
using (
  select {% for k in quoted_keys %}__dbt_keys.{{ k }} as __dbt_key_{{ loop.index }}, {% endfor %}__dbt_q.*
  from (
    {% for source in sources %}select {{ quoted_keys | join(', ') }} from {{ source }}{% if not loop.last %} union {% endif %}{% endfor %}
  ) as __dbt_keys
  left join (
    select *, true as __dbt_mv_present from (
{{ sql }}
    ) as __dbt_model
  ) as __dbt_q
  on {% for k in quoted_keys %}__dbt_q.{{ k }} is not distinct from __dbt_keys.{{ k }}{% if not loop.last %} and {% endif %}{% endfor %}
) as __dbt_src
on {% for k in quoted_keys %}__dbt_mv.{{ k }} is not distinct from __dbt_src.__dbt_key_{{ loop.index }}{% if not loop.last %} and {% endif %}{% endfor %}
when matched and __dbt_src.__dbt_mv_present is null then delete
{% if value_cols -%}
when matched and ({% for c in value_cols %}__dbt_mv.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}) is distinct from ({% for c in value_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
  then update set {% for c in value_cols %}{{ c }} = __dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
{% endif -%}
when not matched and __dbt_src.__dbt_mv_present then insert ({{ all_cols | join(', ') }}) values ({% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro %}


{#-- ---------------------------------------------------------------------------------
     Trigger bookkeeping (shared with the table and incremental materializations)
--------------------------------------------------------------------------------- --#}

{#-- The dbt triggers that maintain mv_relation, on whichever upstream tables carry them. --#}
{% macro duckdb__get_mv_triggers_for(mv_relation) %}
  {% if mv_relation is none or not adapter.supports_triggers() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(mv_relation.database, duckdb__mv_triggers_for_where(mv_relation))) }}
{% endmacro %}

{#-- SQL condition on duckdb_triggers() matching the triggers that maintain mv_relation.
     Also matches the names that pre-release builds of this materialization used
     (dbt_mv__<schema>__<identifier>__<event>), so a rebuild cleans them up. --#}
{% macro duckdb__mv_triggers_for_where(mv_relation) %}
  {% set legacy = [] %}
  {% for event in duckdb__mv_trigger_events() %}
    {% do legacy.append(duckdb__mv_sql_string('dbt_mv__' ~ mv_relation.schema ~ '__' ~ mv_relation.identifier ~ '__' ~ event)) %}
  {% endfor %}
  {{ return("(starts_with(trigger_name, " ~ duckdb__mv_sql_string(duckdb__mv_trigger_prefix(mv_relation))
            ~ ") or trigger_name in (" ~ legacy | join(', ') ~ "))") }}
{% endmacro %}

{#-- The dbt materialized_view triggers defined on `relation`, i.e. the materialized views
     that a write to `relation` refreshes. --#}
{% macro duckdb__get_mv_triggers_on(relation) %}
  {% if relation is none or not adapter.supports_triggers() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(relation.database, duckdb__mv_triggers_on_where(relation))) }}
{% endmacro %}

{% macro duckdb__mv_triggers_on_where(relation) %}
  {{ return("(lower(schema_name) = lower(" ~ duckdb__mv_sql_string(relation.schema) ~ ")"
            ~ " and lower(table_name) = lower(" ~ duckdb__mv_sql_string(relation.identifier) ~ ")"
            ~ " and starts_with(trigger_name, 'dbt_mv:'))") }}
{% endmacro %}

{#-- Both of the above with one duckdb_triggers() query, for the table and incremental
     rebuild paths: {'for': triggers maintaining `relation` (when it was a
     materialized_view), 'on': triggers on `relation` that refresh other views}. A
     trigger in 'for' is never also listed in 'on'. --#}
{% macro duckdb__mv_triggers_for_and_on(relation) %}
  {% if relation is none or not adapter.supports_triggers() %}{{ return({'for': [], 'on': []}) }}{% endif %}
  {% set rows = duckdb__mv_query_triggers(relation.database,
       "(" ~ duckdb__mv_triggers_for_where(relation) ~ " or " ~ duckdb__mv_triggers_on_where(relation) ~ ")") %}
  {% set prefix = duckdb__mv_trigger_prefix(relation) %}
  {% set legacy_prefix = 'dbt_mv__' ~ relation.schema ~ '__' ~ relation.identifier ~ '__' %}
  {% set result = {'for': [], 'on': []} %}
  {% for t in rows %}
    {% if t['trigger_name'].startswith(prefix) or (t['prefix'] is none and t['trigger_name'].startswith(legacy_prefix)) %}
      {% do result['for'].append(t) %}
    {% else %}
      {% do result['on'].append(t) %}
    {% endif %}
  {% endfor %}
  {{ return(result) }}
{% endmacro %}

{#-- Every trigger, on any table, that belongs to the same materialized views as `triggers`. --#}
{% macro duckdb__get_mv_sibling_triggers(database, triggers) %}
  {% if not triggers %}{{ return([]) }}{% endif %}
  {% set conditions = [] %}
  {% for prefix in triggers | map(attribute='prefix') | unique %}
    {% do conditions.append("starts_with(trigger_name, " ~ duckdb__mv_sql_string(prefix) ~ ")") %}
  {% endfor %}
  {{ return(duckdb__mv_query_triggers(database, "(" ~ conditions | join(" or ") ~ ")")) }}
{% endmacro %}

{% macro duckdb__mv_sql_string(value) %}
  {{ return("'" ~ (value | replace("'", "''")) ~ "'") }}
{% endmacro %}

{#-- Rows of duckdb_triggers() in `database` matching `where`, each parsed from its name
     into prefix, mv_schema, mv_identifier, mv_name ('schema.identifier'), event and op.
     Legacy-named rows (see duckdb__get_mv_triggers_for) carry none for those. --#}
{% macro duckdb__mv_query_triggers(database, where) %}
  {% call statement('get_mv_triggers', fetch_result=True) %}
    select trigger_name, database_name, schema_name, table_name
    from duckdb_triggers()
    where lower(database_name) = lower({{ duckdb__mv_sql_string(database) }})
      and {{ where }}
    order by table_name, trigger_name
  {% endcall %}
  {% set table = load_result('get_mv_triggers').table %}
  {% set rows = [] %}
  {% for row in table %}
    {% set parts = row['trigger_name'].split(':') %}
    {% set item = {} %}
    {% for name in table.column_names %}{% do item.update({name: row[name]}) %}{% endfor %}
    {% if parts | length == 5 and parts[0] == 'dbt_mv' %}
      {% set mv_schema = duckdb__mv_decode_name_part(parts[1]) %}
      {% set mv_identifier = duckdb__mv_decode_name_part(parts[2]) %}
      {% do item.update({
        'prefix': parts[:3] | join(':') ~ ':',
        'mv_schema': mv_schema,
        'mv_identifier': mv_identifier,
        'mv_name': mv_schema ~ '.' ~ mv_identifier,
        'event': parts[3],
        'op': parts[4],
      }) %}
    {% else %}
      {#-- A legacy-named trigger: only good for dropping --#}
      {% do item.update({'prefix': none, 'mv_schema': none, 'mv_identifier': none, 'mv_name': row['trigger_name'], 'event': none, 'op': none}) %}
    {% endif %}
    {% do rows.append(item) %}
  {% endfor %}
  {{ return(rows) }}
{% endmacro %}

{% macro duckdb__drop_mv_triggers(triggers) %}
  {% for t in triggers %}
    {% set on_relation = api.Relation.create(database=t['database_name'], schema=t['schema_name'], identifier=t['table_name']) %}
    {% call statement('drop_mv_trigger') -%}
      drop trigger if exists {{ adapter.quote(t['trigger_name']) }} on {{ on_relation.render() }}
    {%- endcall %}
  {% endfor %}
{% endmacro %}

{#--
  Called by the table and incremental materializations before they replace
  `existing_relation` with the freshly built `intermediate_relation` by renaming.

  DuckDB refuses to rename a table that has triggers, and dropping it silently drops them.
  So when dbt materialized_view triggers sit on `existing_relation`:
    - if the new build has the same columns, reload the rows in place (DELETE + INSERT)
      inside the current transaction. The triggers fire and keep every dependent
      materialized view current, and nothing is renamed. Returns true: the caller must
      skip its rename swap and drop `intermediate_relation` instead.
    - if the columns changed, the triggers' refresh SQL may no longer bind, so detach the
      dependent materialized views (drop all their triggers, on every upstream), warn,
      and let the caller swap as usual. Rebuilding the view re-attaches it.

  It also drops triggers that maintain `existing_relation` itself, for a model that is
  switching away from the materialized_view materialization.
--#}
{% macro duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
  {% if existing_relation is none or not existing_relation.is_table or not adapter.supports_triggers() %}
    {{ return(false) }}
  {% endif %}

  {% set found = duckdb__mv_triggers_for_and_on(existing_relation) %}
  {% do duckdb__drop_mv_triggers(found['for']) %}

  {% set triggers = found['on'] %}
  {% if not triggers %}{{ return(false) }}{% endif %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}

  {#-- Reloading in place keeps the existing table's definition, so only do it when the new
       build defines the table the same way: same columns (names, types, defaults,
       nullability) and constraints. DuckLake partitioning and sort order are applied to the
       final table, so a model that configures them is always rebuilt instead. --#}
  {% set same_definition = duckdb__mv_table_definition(existing_relation) == duckdb__mv_table_definition(intermediate_relation) %}
  {% set layout_configured = adapter.is_ducklake(existing_relation) and (
       config.get('partitioned_by') or config.get('partition_by') or config.get('sorted_by') or config.get('sort_by')) %}

  {% if same_definition and not layout_configured %}
    {{ log("Reloading " ~ existing_relation ~ " in place so its triggers refresh the materialized view(s) " ~ mv_names, info=True) }}
    {% call statement('mv_reload_delete') -%}
      delete from {{ existing_relation }}
    {%- endcall %}
    {% call statement('mv_reload_insert') -%}
      insert into {{ existing_relation }} select * from {{ intermediate_relation }}
    {%- endcall %}
    {{ return(true) }}
  {% endif %}

  {% do duckdb__mv_detach(existing_relation, triggers,
       "The columns or constraints of " ~ existing_relation ~ " changed" if not same_definition
       else existing_relation ~ " configures DuckLake partitioning or sort order, so it is rebuilt rather than reloaded") %}
  {{ return(false) }}
{% endmacro %}

{#-- Column definitions and constraints of a table, for comparing two builds of it. --#}
{% macro duckdb__mv_table_definition(relation) %}
  {% set where %}
    lower(database_name) = lower({{ duckdb__mv_sql_string(relation.database) }})
    and lower(schema_name) = lower({{ duckdb__mv_sql_string(relation.schema) }})
    and lower(table_name) = lower({{ duckdb__mv_sql_string(relation.identifier) }})
  {% endset %}
  {% call statement('mv_table_definition', fetch_result=True) %}
    select 'column' as kind, column_index::varchar || ' ' || lower(column_name) || ' ' || data_type
             || ' default=' || coalesce(column_default, '') || ' nullable=' || is_nullable::varchar as definition
    from duckdb_columns() where {{ where }}
    union all
    select 'constraint', constraint_type || ' ' || coalesce(expression, '') || ' '
             || lower(list_sort(constraint_column_names)::varchar)
    from duckdb_constraints() where {{ where }}
    order by all
  {% endcall %}
  {% set definition = [] %}
  {% for row in load_result('mv_table_definition').table %}{% do definition.append(row[0] ~ ': ' ~ row[1]) %}{% endfor %}
  {{ return(definition) }}
{% endmacro %}

{#--
  Called before the table and incremental materializations drop `relation` to recreate it
  under the same name (DuckLake SQL models, and tables with foreign keys). The drop would
  silently take any materialized_view triggers with it, and there is no intermediate table
  to reload from, so detach the dependent materialized views and warn instead.
--#}
{% macro duckdb__mv_prepare_drop(relation) %}
  {% if relation is none or not relation.is_table or not adapter.supports_triggers() %}
    {{ return(none) }}
  {% endif %}
  {% set found = duckdb__mv_triggers_for_and_on(relation) %}
  {% do duckdb__drop_mv_triggers(found['for']) %}
  {% set triggers = found['on'] %}
  {% if triggers %}
    {% do duckdb__mv_detach(relation, triggers, relation ~ " is rebuilt by dropping and recreating it") %}
  {% endif %}
{% endmacro %}

{#-- Drop every trigger of the materialized views that `triggers` (on `relation`) belong to,
     on all their upstreams, so none is left refreshing with SQL that may no longer bind. --#}
{% macro duckdb__mv_detach(relation, triggers, reason) %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}
  {% do exceptions.warn(reason ~ ", so the materialized view(s) " ~ mv_names ~ " can no longer be refreshed by trigger. dbt dropped their triggers: they keep their current rows but stop updating until you rebuild them (dbt run -s <view>).") %}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_sibling_triggers(relation.database, triggers)) %}
{% endmacro %}

{#-- The incremental merge strategy can't run against a table that has triggers. --#}
{% macro duckdb__mv_check_incremental_strategy(target_relation, strategy) %}
  {% if strategy == 'merge' %}
    {% set triggers = duckdb__get_mv_triggers_on(target_relation) %}
    {% if triggers %}
      {% do exceptions.raise_compiler_error("Can't run incremental_strategy='merge' on " ~ target_relation ~ ": DuckDB doesn't support MERGE INTO a table with triggers, and the materialized view(s) " ~ (triggers | map(attribute='mv_name') | unique | sort | join(', ')) ~ " keep themselves current with triggers on it. Use incremental_strategy='delete+insert' instead.") %}
    {% endif %}
  {% endif %}
{% endmacro %}
