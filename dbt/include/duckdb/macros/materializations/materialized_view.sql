{#--
  materialized_view: a table that DuckDB keeps current with statement-level triggers.

  dbt builds the table from the model SQL, then creates three AFTER INSERT / UPDATE /
  DELETE ... FOR EACH STATEMENT triggers on every upstream base table (refs and sources,
  resolved through ephemeral models). Each trigger runs one MERGE that refreshes the
  table inside the transaction of the write that fired it.

  Requires DuckDB >= 2.0 (CREATE TRIGGER).

  Config:
    refresh:      'full' (default) recomputes the whole model on every upstream write.
                  'keyed' recomputes only the `refresh_key` values touched by the write.
    refresh_key:  column name or list of column names. Must be unique in the model output.
                  Required for 'keyed'. Optional for 'full', where it lets the refresh
                  update changed rows in place instead of replacing every row.

  Triggers are named dbt_mv__<mv schema>__<mv identifier>__<event>. DuckDB scopes trigger
  names to their table, so every upstream of one materialized view carries the same three
  names, and dbt finds them again through duckdb_triggers().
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
  {%- set upstreams = duckdb__mv_upstream_relations(model, target_relation) -%}

  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {#-- The old triggers MERGE into the table we are about to rename, which DuckDB refuses
       while they exist, and an upstream may have left the model since the last build. --#}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(target_relation)) %}

  {% call statement('main') -%}
    {{- create_table_as(False, intermediate_relation, compiled_code) }}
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
    {%- set keyed = refresh == 'keyed' and duckdb__mv_relation_has_columns(upstream, refresh_key) -%}
    {% if refresh == 'keyed' and not keyed %}
      {{ log("materialized_view " ~ target_relation ~ ": upstream " ~ upstream ~ " lacks refresh_key column(s) " ~ refresh_key | join(', ') ~ ", so writes to it trigger a full refresh", info=True) }}
    {% endif %}
    {% for event in duckdb__mv_trigger_events() %}
      {% call statement('create_trigger_' ~ event) -%}
        {{ duckdb__mv_create_trigger_sql(target_relation, upstream, event, compiled_code, columns, refresh_key, keyed) }}
      {%- endcall %}
    {% endfor %}
  {% endfor %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=True) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}
  {% do persist_docs(target_relation, model) %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  {{ drop_relation_if_exists(backup_relation) }}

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


{#-- ---------------------------------------------------------------------------------
     Upstream discovery
--------------------------------------------------------------------------------- --#}

{% macro duckdb__mv_upstream_relations(model, mv_relation) %}
  {% set state = {'relations': [], 'rendered': [], 'seen': []} %}
  {% do duckdb__mv_collect_upstreams(model.depends_on.nodes, mv_relation, state) %}
  {% if state['relations'] | length == 0 %}
    {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " has no upstream ref() or source() tables, so there is nothing to trigger a refresh") %}
  {% endif %}
  {{ return(state['relations']) }}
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
          {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which is also a materialized_view. Chaining isn't supported: DuckDB rejects a trigger that MERGEs into a table that has triggers of its own.") %}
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

{% macro duckdb__mv_trigger_name(mv_relation, event) %}
  {{ return('dbt_mv__' ~ mv_relation.schema ~ '__' ~ mv_relation.identifier ~ '__' ~ event) }}
{% endmacro %}

{% macro duckdb__mv_create_trigger_sql(mv_relation, upstream, event, sql, columns, refresh_key, keyed) -%}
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
    {%- set body = duckdb__mv_keyed_refresh_sql(mv_relation, sql, columns, refresh_key, sources) -%}
  {%- else -%}
    {%- set referencing = '' -%}
    {%- set body = duckdb__mv_full_refresh_sql(mv_relation, sql, columns, refresh_key) -%}
  {%- endif -%}
create trigger {{ adapter.quote(duckdb__mv_trigger_name(mv_relation, event)) }}
after {{ event }} on {{ upstream.render() }} {{ referencing }}
for each statement
{{ body }}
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
  {% set names = [] %}
  {% for event in duckdb__mv_trigger_events() %}
    {% do names.append("'" ~ (duckdb__mv_trigger_name(mv_relation, event) | replace("'", "''")) ~ "'") %}
  {% endfor %}
  {% call statement('get_mv_triggers_for', fetch_result=True) %}
    select trigger_name, database_name, schema_name, table_name
    from duckdb_triggers()
    where lower(database_name) = lower('{{ mv_relation.database }}')
      and trigger_name in ({{ names | join(', ') }})
  {% endcall %}
  {{ return(duckdb__mv_trigger_rows(load_result('get_mv_triggers_for').table)) }}
{% endmacro %}

{#-- The dbt materialized_view triggers defined on `relation`, i.e. the materialized views
     that a write to `relation` refreshes. Each row also names the view it refreshes. --#}
{% macro duckdb__get_mv_triggers_on(relation) %}
  {% if relation is none or not adapter.supports_triggers() %}{{ return([]) }}{% endif %}
  {% call statement('get_mv_triggers_on', fetch_result=True) %}
    select trigger_name, database_name, schema_name, table_name,
           regexp_extract(sql, '(?i)\bMERGE INTO (.+?) AS __dbt_mv\b', 1) as mv_name
    from duckdb_triggers()
    where lower(database_name) = lower('{{ relation.database }}')
      and lower(schema_name) = lower('{{ relation.schema }}')
      and lower(table_name) = lower('{{ relation.identifier }}')
      and starts_with(trigger_name, 'dbt_mv__')
  {% endcall %}
  {{ return(duckdb__mv_trigger_rows(load_result('get_mv_triggers_on').table)) }}
{% endmacro %}

{#-- Every trigger, on any table, that belongs to the same materialized views as `triggers`. --#}
{% macro duckdb__get_mv_sibling_triggers(database, triggers) %}
  {% if not triggers %}{{ return([]) }}{% endif %}
  {% set bases = [] %}
  {% for t in triggers %}
    {% do bases.append("'" ~ (modules.re.sub('__(insert|update|delete)$', '', t['trigger_name']) | replace("'", "''")) ~ "'") %}
  {% endfor %}
  {% call statement('get_mv_sibling_triggers', fetch_result=True) %}
    select trigger_name, database_name, schema_name, table_name
    from duckdb_triggers()
    where lower(database_name) = lower('{{ database }}')
      and regexp_replace(trigger_name, '__(insert|update|delete)$', '') in ({{ bases | unique | join(', ') }})
  {% endcall %}
  {{ return(duckdb__mv_trigger_rows(load_result('get_mv_sibling_triggers').table)) }}
{% endmacro %}

{% macro duckdb__mv_trigger_rows(table) %}
  {% set rows = [] %}
  {% for row in table %}
    {% set item = {} %}
    {% for name in table.column_names %}{% do item.update({name: row[name]}) %}{% endfor %}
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

  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(existing_relation)) %}

  {% set triggers = duckdb__get_mv_triggers_on(existing_relation) %}
  {% if not triggers %}{{ return(false) }}{% endif %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}

  {% set old_columns = [] %}
  {% for c in adapter.get_columns_in_relation(existing_relation) %}{% do old_columns.append((c.name | lower, c.data_type | lower)) %}{% endfor %}
  {% set new_columns = [] %}
  {% for c in adapter.get_columns_in_relation(intermediate_relation) %}{% do new_columns.append((c.name | lower, c.data_type | lower)) %}{% endfor %}

  {% if old_columns == new_columns %}
    {{ log("Reloading " ~ existing_relation ~ " in place so its triggers refresh the materialized view(s) " ~ mv_names, info=True) }}
    {% call statement('mv_reload_delete') -%}
      delete from {{ existing_relation }}
    {%- endcall %}
    {% call statement('mv_reload_insert') -%}
      insert into {{ existing_relation }} select * from {{ intermediate_relation }}
    {%- endcall %}
    {{ return(true) }}
  {% endif %}

  {% do duckdb__mv_detach(existing_relation, triggers, "The columns of " ~ existing_relation ~ " changed") %}
  {{ return(false) }}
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
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(relation)) %}
  {% set triggers = duckdb__get_mv_triggers_on(relation) %}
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
