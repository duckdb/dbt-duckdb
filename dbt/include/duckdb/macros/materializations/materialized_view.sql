{#--
  materialized_view: a table kept current by triggers on its upstream tables. dbt's default
  materialized_view materialization runs it; these are the macros it dispatches to. Behaviour,
  config and trigger naming are documented in the README.
--#}

{#-- A DuckDBMaterializedViewConfig (relation_configs/materialized_view.py) --#}
{% macro duckdb__mv_desired_state(mv_relation, quiet=false) %}
  {% do adapter.require_triggers("The materialized_view materialization") %}
  {#-- The header would apply to the initial build but not to the refreshes the triggers run --#}
  {% if config.get('sql_header') %}
    {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ ": sql_header isn't supported, since the triggers that refresh the view run the model SQL without it. Move the setup into the model SQL, or use a table materialization.") %}
  {% endif %}
  {%- set settings = api.Relation.materialized_view_settings(
        config.get('refresh'), config.get('refresh_key'), config.get('refresh_strategy'),
        config.get('refresh_key_upstreams'), config.get('indexes')) -%}
  {%- set upstream_info = duckdb__mv_upstream_relations(model, mv_relation) -%}
  {%- set keyed_upstreams = duckdb__mv_keyed_upstreams(mv_relation, upstream_info, settings, quiet) -%}
  {%- if not quiet -%}
    {%- for upstream in upstream_info['relations'] if upstream.render() in keyed_upstreams -%}
      {%- set key_types = adapter.existing_key_constraint_types(upstream) -%}
      {%- if 'primary_key' in key_types or 'unique' in key_types -%}
        {%- do exceptions.warn("materialized_view " ~ mv_relation ~ ": DuckDB rejects INSERT ... ON CONFLICT DO UPDATE and INSERT OR REPLACE on " ~ upstream ~ " while it has the keyed (REFERENCING) triggers this view adds. Upsert into it with MERGE, or set refresh_key_upstreams so it isn't keyed.") -%}
      {%- endif -%}
    {%- endfor -%}
  {%- endif -%}
  {{ return(settings.with_definition(duckdb__mv_strip_sql(compiled_code), upstream_info['relations'], keyed_upstreams)) }}
{% endmacro %}

{#-- None when up to date, else a DuckDBMaterializedViewConfigChangeset --#}
{% macro duckdb__get_materialized_view_configuration_changes(existing_relation, new_config) %}
  {% set state = duckdb__mv_desired_state(existing_relation.incorporate(type='table'), quiet=true) %}
  {% set existing_columns = [] %}
  {% for c in adapter.get_columns_in_relation(existing_relation) %}{% do existing_columns.append((c.name, c.dtype)) %}{% endfor %}
  {% set new_columns = [] %}
  {% for c in duckdb__mv_query_columns(state.sql) %}{% do new_columns.append((c['name'], c['dtype'])) %}{% endfor %}
  {% set changes = state.changeset(duckdb__get_mv_triggers_for(existing_relation), existing_columns, new_columns) %}
  {% if changes is not none %}
    {#-- dbt's continue / fail messages don't say what changed --#}
    {{ log("materialized_view " ~ existing_relation ~ ": " ~ changes.reasons | join('; '), info=True) }}
  {% endif %}
  {{ return(changes) }}
{% endmacro %}

{#-- The columns `sql` returns, as DESCRIBE reports them: [{'name', 'dtype'}]. --#}
{% macro duckdb__mv_query_columns(sql) %}
  {#-- auto_begin=False: a lookup must not open a transaction (see drop_indexes_on_relation) --#}
  {% call statement('mv_query_columns', fetch_result=True, auto_begin=False) %}
    select column_name, column_type from (describe select * from (
{{ sql }}
    ) as __dbt_mv_columns)
  {% endcall %}
  {% set columns = [] %}
  {% for row in load_result('mv_query_columns').table %}{% do columns.append({'name': row[0], 'dtype': row[1]}) %}{% endfor %}
  {{ return(columns) }}
{% endmacro %}

{#-- dbt's get_create_materialized_view_as_sql: the table, then its triggers. --#}
{% macro duckdb__get_create_materialized_view_as_sql(relation, sql) %}
  {%- set target_relation = relation.incorporate(type='table') -%}
  {%- do duckdb__mv_ensure_transaction(target_relation) -%}
  {%- set state = duckdb__mv_desired_state(target_relation) -%}
  {#-- A table that other views watch would be dropped with their triggers, and becoming a
       materialized_view would chain them --#}
  {%- set watchers = duckdb__get_mv_triggers_on(target_relation) -%}
  {%- if watchers -%}
    {%- do exceptions.raise_compiler_error("materialized_view " ~ target_relation ~ ": the materialized view(s) " ~ (watchers | map(attribute='mv_name') | unique | sort | join(', ')) ~ " read " ~ target_relation ~ ", and a materialized_view can't feed another (chaining isn't supported). Change those views first, or keep this model a table.") -%}
  {%- endif -%}
  {%- do duckdb__mv_check_merge_conflicts(target_relation, state.upstreams, state.refresh_strategy) -%}
  {%- set columns = duckdb__mv_query_columns(state.sql) -%}
  {%- do duckdb__mv_validate_refresh_key(target_relation, columns, state.refresh_key) -%}
  {{ create_table_as(False, target_relation, state.sql) }};
  {%- for index_dict in config.get('indexes', []) %}
  {{ get_create_index_sql(target_relation, index_dict) }};
  {%- endfor %}
  {{ duckdb__mv_triggers_sql(target_relation, columns, state) }}
{% endmacro %}

{#-- The triggers keep the view current --#}
{% macro duckdb__refresh_materialized_view(relation) %}
  {{ return("-- " ~ relation ~ " is kept current by its triggers") }}
{% endmacro %}

{#-- Without a rebuild the rows are current, so only the triggers and indexes are swapped --#}
{% macro duckdb__get_alter_materialized_view_as_sql(relation, configuration_changes, sql, existing_relation, backup_relation, intermediate_relation) %}
  {% if configuration_changes.requires_full_refresh %}
    {{ return(get_replace_sql(existing_relation, relation, sql)) }}
  {% endif %}
  {%- set target_relation = relation.incorporate(type='table') -%}
  {%- do duckdb__mv_ensure_transaction(target_relation) -%}
  {%- set state = duckdb__mv_desired_state(target_relation) -%}
  {%- do duckdb__mv_check_merge_conflicts(target_relation, state.upstreams, state.refresh_strategy) -%}
  {%- set columns = adapter.get_columns_in_relation(target_relation) -%}
  {%- do duckdb__mv_validate_refresh_key(target_relation, columns, state.refresh_key) -%}
  {%- do drop_indexes_on_relation(target_relation) -%}
  {%- set create_indexes -%}
    {%- for index_dict in config.get('indexes', []) %}
  {{ get_create_index_sql(target_relation, index_dict) }};
    {%- endfor %}
  {%- endset -%}
  {{ return(duckdb__mv_drop_triggers_sql(duckdb__get_mv_triggers_for(target_relation)) ~ create_indexes ~ duckdb__mv_triggers_sql(target_relation, columns, state)) }}
{% endmacro %}

{#-- Run the build in a transaction even with disable_transactions, so a failure (e.g. the
     refresh_key check, or a failed insert while reloading an upstream in place) rolls back
     instead of leaving a view without triggers or an upstream without rows. --#}
{% macro duckdb__mv_ensure_transaction(relation) %}
  {% if adapter.catalog_supports_transactions(relation) %}
    {% do adapter.ensure_transaction() %}
  {% endif %}
{% endmacro %}

{#-- dbt's drop_materialized_view: its triggers, then its table. --#}
{% macro duckdb__drop_materialized_view(relation) -%}
  {{ duckdb__mv_drop_triggers_sql(duckdb__get_mv_triggers_for(relation)) }}
  {{ drop_table(relation.incorporate(type='table')) }}
{%- endmacro %}

{#-- A non-unique refresh_key would make the refresh MERGE fail, aborting the upstream write
     that fired it, so check it at build time. --#}
{% macro duckdb__mv_triggers_sql(target_relation, columns, state) -%}
  {%- do adapter.note_mv_triggers_created() -%}
  {%- if state.refresh_key %}
    {%- set quoted = [] -%}
    {%- for key in state.refresh_key %}{%- do quoted.append(adapter.quote(key)) -%}{%- endfor %}
select case when count(*) > 0 then error({{ duckdb__mv_sql_string("materialized_view " ~ target_relation ~ ": refresh_key (" ~ state.refresh_key | join(', ') ~ ") is not unique in the model's output") }}) end
from (select 1 from {{ target_relation }} group by {{ quoted | join(', ') }} having count(*) > 1);
  {%- endif %}
  {%- for upstream in state.upstreams %}
    {%- set keyed = upstream.render() in state.keyed_upstreams -%}
    {%- for event in duckdb__mv_trigger_events() %}
      {%- for op in duckdb__mv_trigger_ops(state.refresh_strategy) %}
{{ duckdb__mv_create_trigger_sql(target_relation, upstream, event, op, state.sql, columns, state.refresh_key, keyed, state.version) }};
      {%- endfor %}
    {%- endfor %}
  {%- endfor %}
{%- endmacro %}


{#-- ---------------------------------------------------------------------------------
     Config
--------------------------------------------------------------------------------- --#}

{#-- DuckDB 2.0.x fails every write to a table with two same-event MERGE triggers. The adapter
     claim covers views built concurrently in one run. --#}
{% macro duckdb__mv_check_merge_conflicts(mv_relation, upstreams, refresh_strategy) %}
  {% if refresh_strategy != 'merge' %}
    {{ return(none) }}
  {% endif %}
  {% for upstream in upstreams %}
    {% set others = [] %}
    {% for t in duckdb__get_mv_triggers_on(upstream) if t['op'] == 'merge' and (t['prefix'] or '') | lower != duckdb__mv_trigger_prefix(mv_relation) | lower %}
      {% do others.append(t['mv_name']) %}
    {% endfor %}
    {% if others %}
      {% do exceptions.raise_compiler_error(duckdb__mv_merge_conflict_message(mv_relation, upstream, others)) %}
    {% endif %}
  {% endfor %}
  {#-- All upstreams at once: claimed one by one, two views with the same upstreams in
       another order could each take one and both be refused --#}
  {#-- Claims of views that were committed are kept for the run: a later build's snapshot
       can predate that commit, so its catalog check above would miss their triggers --#}
  {% set conflict = adapter.claim_mv_merge_upstreams(upstreams | map('string') | list, mv_relation.render(), model.unique_id, mv_relation.database, duckdb__mv_trigger_prefix(mv_relation)) %}
  {% if conflict %}
    {% do exceptions.raise_compiler_error(duckdb__mv_merge_conflict_message(mv_relation, conflict[0], [conflict[1]]) ~ " (That view is built by this dbt run.)") %}
  {% endif %}
{% endmacro %}

{% macro duckdb__mv_merge_conflict_message(mv_relation, upstream, others) %}
  {{ return("materialized_view " ~ mv_relation ~ ": refresh_strategy='merge' can't share upstream " ~ upstream ~ " with the merge materialized view(s) " ~ (others | unique | sort | join(', ')) ~ ". DuckDB 2.0.x fails every write to a table with two MERGE triggers for the same event. Use refresh_strategy='delete+insert' (the default) for this view.") }}
{% endmacro %}

{% macro duckdb__mv_validate_refresh_key(relation, columns, refresh_key) %}
  {%- set names = columns | map(attribute='name') | map('lower') | list -%}
  {% for key in refresh_key %}
    {% if key | lower not in names %}
      {% do exceptions.raise_compiler_error("materialized_view " ~ relation ~ ": refresh_key column '" ~ key ~ "' is not in the model's output") %}
    {% endif %}
  {% endfor %}
{% endmacro %}


{#-- A trailing ';' would end the trigger statement the SQL is embedded in --#}
{% macro duckdb__mv_strip_sql(sql) %}
  {{ return(api.Relation.strip_mv_sql(sql)) }}
{% endmacro %}

{#-- The rendered upstream relations that get keyed triggers. --#}
{% macro duckdb__mv_keyed_upstreams(mv_relation, upstream_info, settings, quiet=false) %}
  {% if not settings.is_keyed %}{{ return([]) }}{% endif %}
  {% set refresh_key = settings.refresh_key %}
  {% set chosen = settings.refresh_key_upstreams %}
  {% set keyed = [] %}
  {% if chosen is none %}
    {% for upstream in upstream_info['relations'] %}
      {% if duckdb__mv_relation_has_columns(upstream, refresh_key) %}
        {% do keyed.append(upstream.render()) %}
      {% elif not quiet %}
        {{ log("materialized_view " ~ mv_relation ~ ": upstream " ~ upstream ~ " lacks refresh_key column(s) " ~ refresh_key | join(', ') ~ ", so writes to it trigger a full refresh", info=True) }}
      {% endif %}
    {% endfor %}
    {% if keyed and not quiet %}
      {{ log("materialized_view " ~ mv_relation ~ ": treating " ~ keyed | join(', ') ~ " as keyed by " ~ refresh_key | join(', ') ~ " because they have those columns; set refresh_key_upstreams to choose", info=True) }}
    {% endif %}
    {{ return(keyed) }}
  {% endif %}

  {% set names = chosen | list %}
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
          {#-- ref() honours --defer / --favor-state. A view whose SQL reads a deferred
               (other environment's) table would need triggers on that table, which then
               outlive this environment, so that's refused. --#}
          {% set target = duckdb__mv_resolved_upstream(node) %}
          {#-- Before get_relation, which would match a same-named table and drop the location --#}
          {% if target.external %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which reads an external location (" ~ target.external ~ "). DuckDB triggers only fire on tables; load it into a table model, or use a table materialization here.") %}
          {% endif %}
          {% set own_identifier = node.identifier if node.resource_type == 'source' else (node.alias or node.name) %}
          {% set resolved_to = ((target.database or '') ~ '.' ~ (target.schema or '') ~ '.' ~ (target.identifier or '')) | lower %}
          {% if resolved_to != ((node.database or '') ~ '.' ~ (node.schema or '') ~ '.' ~ (own_identifier or '')) | lower %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which this run resolves to " ~ target ~ " (deferred, e.g. --defer / --favor-state) rather than its own location. The view's triggers would go on that other environment's table, so build " ~ node.name ~ " in this target first, or run without deferring it.") %}
          {% endif %}
          {% set identifier = target.identifier %}
          {% if (target.database or '') | lower != (mv_relation.database or '') | lower %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ " in database '" ~ target.database ~ "', but DuckDB triggers can't reach across databases. Move it into '" ~ mv_relation.database ~ "' or use a table materialization.") %}
          {% endif %}
          {% set relation = adapter.get_relation(database=target.database, schema=target.schema, identifier=identifier) %}
          {% if relation is none %}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", which isn't a table in database '" ~ target.database ~ "'. Triggers can only watch tables (not files, external locations or other catalogs). Build it first, or use a table materialization.") %}
          {% elif relation.is_materialized_view %}
            {#-- Also catches a source() over another view's table --#}
            {% do exceptions.raise_compiler_error("materialized_view " ~ mv_relation ~ " depends on " ~ label ~ ", whose table " ~ relation ~ " is a materialized_view. Chaining isn't supported (among other things, DuckDB rejects a trigger that MERGEs into a table that has triggers of its own).") %}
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

{#-- The relation the model's ref() / source() renders for `node`. ref() only resolves the
     model's direct dependencies; for upstreams reached through an ephemeral model, its
     deferral logic is mirrored below. --#}
{% macro duckdb__mv_resolved_upstream(node) %}
  {% if node.resource_type == 'source' %}
    {{ return(source(node.source_name, node.name)) }}
  {% elif node.unique_id in model.depends_on.nodes %}
    {% if node.get('version') is not none %}
      {{ return(ref(node.package_name, node.name, v=node.get('version'))) }}
    {% endif %}
    {{ return(ref(node.package_name, node.name)) }}
  {% endif %}
  {#-- Reached through an ephemeral model, so ref() can't be called here. Mirror its deferral:
       the deferred relation is used when the node is favored from state, or isn't built
       in this target. --#}
  {% set own = api.Relation.create(database=node.database, schema=node.schema, identifier=node.alias or node.name) %}
  {% set deferred = node.get('defer_relation') %}
  {% set deferral = adapter.deferral_args() %}
  {% if deferred and deferral['defer'] and (
       (deferral['favor_state'] and node.unique_id not in selected_resources)
       or adapter.get_relation(database=own.database, schema=own.schema, identifier=own.identifier) is none) %}
    {{ return(api.Relation.create(database=deferred['database'], schema=deferred['schema'], identifier=deferred['alias'] or deferred['name'])) }}
  {% endif %}
  {{ return(own) }}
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

{#-- 'dbt_mv:<schema>:<identifier>:'. The encoded parts hold no ':', so the prefix of one view
     is never a prefix of another's. --#}
{% macro duckdb__mv_trigger_prefix(mv_relation) %}
  {{ return('dbt_mv:' ~ duckdb__mv_encode_name_part(mv_relation.schema) ~ ':' ~ duckdb__mv_encode_name_part(mv_relation.identifier) ~ ':') }}
{% endmacro %}

{% macro duckdb__mv_trigger_name(mv_relation, event, op, version) %}
  {{ return(duckdb__mv_trigger_prefix(mv_relation) ~ event ~ ':' ~ op ~ ':' ~ version) }}
{% endmacro %}

{% macro duckdb__mv_create_trigger_sql(mv_relation, upstream, event, op, sql, columns, refresh_key, keyed, version) -%}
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
create trigger {{ adapter.quote(duckdb__mv_trigger_name(mv_relation, event, op, version)) }}
after {{ event }} on {{ upstream.render() }} {{ referencing }}
for each statement
{{ body }}
{%- endmacro %}

{% macro duckdb__mv_touched_keys_sql(quoted_keys, sources) -%}
  {% for source in sources %}select {{ quoted_keys | join(', ') }} from {{ source }}{% if not loop.last %} union {% endif %}{% endfor %}
{%- endmacro %}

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

{#-- Whether a matched row's values changed. VARCHAR values compare with the binary (C)
     collation: under a NOCASE column or session collation 'basic' equals 'Basic', and the
     update would be skipped. --#}
{% macro duckdb__mv_changed_sql(value_cols, columns) -%}
  {%- set varchar = [] -%}
  {%- for c in columns if (c.dtype or '') | upper == 'VARCHAR' -%}{%- do varchar.append(adapter.quote(c.name)) -%}{%- endfor -%}
  {%- set mv = [] -%}{%- set src = [] -%}
  {%- for c in value_cols -%}
    {%- set suffix = ' collate c' if c in varchar else '' -%}
    {%- do mv.append('__dbt_mv.' ~ c ~ suffix) -%}
    {%- do src.append('__dbt_src.' ~ c ~ suffix) -%}
  {%- endfor -%}
({{ mv | join(', ') }}) is distinct from ({{ src | join(', ') }})
{%- endmacro %}

{#-- Without a key, ON FALSE replaces every row: matching on all columns would collapse
     duplicate rows. --#}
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
when matched and {{ duckdb__mv_changed_sql(value_cols, columns) }}
  then update set {% for c in value_cols %}{{ c }} = __dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
{% endif -%}
{%- else -%}
on false
{% endif -%}
when not matched then insert ({{ all_cols | join(', ') }}) values ({% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
when not matched by source then delete
{%- endmacro %}

{#-- __dbt_mv_present is null for a touched key whose group no longer exists: delete it.
     Keys must be distinct, or a key touched twice in one statement is inserted twice. --#}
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
    select distinct * from ({{ duckdb__mv_touched_keys_sql(quoted_keys, sources) }})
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
when matched and {{ duckdb__mv_changed_sql(value_cols, columns) }}
  then update set {% for c in value_cols %}{{ c }} = __dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
{% endif -%}
when not matched and __dbt_src.__dbt_mv_present then insert ({{ all_cols | join(', ') }}) values ({% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
{%- endmacro %}


{#-- ---------------------------------------------------------------------------------
     Trigger bookkeeping (shared with the table and incremental materializations)
--------------------------------------------------------------------------------- --#}

{#-- 'for' = the triggers that maintain mv_relation (on its upstreams); 'on' = the triggers on
     a table that refresh other views. --#}
{% macro duckdb__get_mv_triggers_for(mv_relation) %}
  {% if mv_relation is none or not adapter.mv_triggers_may_exist() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(mv_relation.database, duckdb__mv_triggers_for_where(mv_relation))) }}
{% endmacro %}

{#-- Also matches pre-release names (dbt_mv__<schema>__<identifier>__<event>) so a rebuild
     drops them. --#}
{% macro duckdb__mv_triggers_for_where(mv_relation) %}
  {% set legacy = [] %}
  {% for event in duckdb__mv_trigger_events() %}
    {% do legacy.append(duckdb__mv_sql_string(('dbt_mv__' ~ mv_relation.schema ~ '__' ~ mv_relation.identifier ~ '__' ~ event) | lower)) %}
  {% endfor %}
  {#-- Lowercased: trigger names are case-insensitive in DuckDB, and the configured schema or
       alias can differ in case from the catalog's when quoting is off --#}
  {{ return("(starts_with(lower(trigger_name), " ~ duckdb__mv_sql_string(duckdb__mv_trigger_prefix(mv_relation) | lower)
            ~ ") or lower(trigger_name) in (" ~ legacy | join(', ') ~ "))") }}
{% endmacro %}

{% macro duckdb__get_mv_triggers_on(relation) %}
  {% if relation is none or not adapter.mv_triggers_may_exist() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(relation.database, duckdb__mv_triggers_on_where(relation))) }}
{% endmacro %}

{% macro duckdb__mv_triggers_on_where(relation) %}
  {{ return("(lower(schema_name) = lower(" ~ duckdb__mv_sql_string(relation.schema) ~ ")"
            ~ " and lower(table_name) = lower(" ~ duckdb__mv_sql_string(relation.identifier) ~ ")"
            ~ " and starts_with(trigger_name, 'dbt_mv:'))") }}
{% endmacro %}

{#-- Both in one query, for the rebuild paths. --#}
{% macro duckdb__mv_triggers_for_and_on(relation) %}
  {% if relation is none or not adapter.mv_triggers_may_exist() %}{{ return({'for': [], 'on': []}) }}{% endif %}
  {% set rows = duckdb__mv_query_triggers(relation.database,
       "(" ~ duckdb__mv_triggers_for_where(relation) ~ " or " ~ duckdb__mv_triggers_on_where(relation) ~ ")") %}
  {% set prefix = duckdb__mv_trigger_prefix(relation) | lower %}
  {% set legacy_prefix = ('dbt_mv__' ~ relation.schema ~ '__' ~ relation.identifier ~ '__') | lower %}
  {% set result = {'for': [], 'on': []} %}
  {% for t in rows %}
    {% set name = t['trigger_name'] | lower %}
    {% if name.startswith(prefix) or (t['prefix'] is none and name.startswith(legacy_prefix)) %}
      {% do result['for'].append(t) %}
    {% else %}
      {% do result['on'].append(t) %}
    {% endif %}
  {% endfor %}
  {{ return(result) }}
{% endmacro %}

{% macro duckdb__get_mv_sibling_triggers(database, triggers) %}
  {% if not triggers %}{{ return([]) }}{% endif %}
  {% set conditions = [] %}
  {% for prefix in triggers | map(attribute='prefix') | unique %}
    {% do conditions.append("starts_with(lower(trigger_name), " ~ duckdb__mv_sql_string(prefix | lower) ~ ")") %}
  {% endfor %}
  {{ return(duckdb__mv_query_triggers(database, "(" ~ conditions | join(" or ") ~ ")")) }}
{% endmacro %}

{#-- Qualify the columns: duckdb_triggers() has database_name, schema_name and table_name too --#}
{% macro duckdb__mv_is_materialized_view_sql(database_col, schema_col, table_col) -%}
  exists (
    select 1 from duckdb_triggers() __dbt_mv_t
    where __dbt_mv_t.database_name = {{ database_col }}
      and starts_with(lower(__dbt_mv_t.trigger_name),
        lower('dbt_mv:' || replace(replace({{ schema_col }}, '%', '%25'), ':', '%3A')
        || ':' || replace(replace({{ table_col }}, '%', '%25'), ':', '%3A') || ':'))
  )
{%- endmacro %}

{% macro duckdb__mv_sql_string(value) %}
  {{ return("'" ~ (value | replace("'", "''")) ~ "'") }}
{% endmacro %}

{#-- Legacy-named rows carry none for the fields parsed from the name. --#}
{% macro duckdb__mv_query_triggers(database, where) %}
  {% call statement('get_mv_triggers', fetch_result=True, auto_begin=False) %}
    select trigger_name, database_name, schema_name, table_name
    from duckdb_triggers()
    where lower(database_name) = lower({{ duckdb__mv_sql_string(database) }})
      and {{ where }}
    order by table_name, trigger_name
  {% endcall %}
  {% set table = load_result('get_mv_triggers').table %}
  {% set rows = [] %}
  {% for row in table %}
    {% set item = {} %}
    {% for name in table.column_names %}{% do item.update({name: row[name]}) %}{% endfor %}
    {% set parsed = api.Relation.parse_mv_trigger_name(row['trigger_name']) %}
    {% if parsed %}
      {% do item.update({'prefix': parsed.prefix, 'mv_schema': parsed.mv_schema, 'mv_identifier': parsed.mv_identifier,
                         'mv_name': parsed.mv_name, 'event': parsed.event, 'op': parsed.op, 'version': parsed.version}) %}
    {% else %}
      {% do item.update({'prefix': none, 'mv_schema': none, 'mv_identifier': none, 'mv_name': row['trigger_name'], 'event': none, 'op': none, 'version': none}) %}
    {% endif %}
    {% do rows.append(item) %}
  {% endfor %}
  {{ return(rows) }}
{% endmacro %}

{% macro duckdb__mv_drop_triggers_sql(triggers) -%}
  {%- for t in triggers %}
drop trigger if exists {{ adapter.quote(t['trigger_name']) }} on {{ api.Relation.create(database=t['database_name'], schema=t['schema_name'], identifier=t['table_name']).render() }};
  {%- endfor %}
{%- endmacro %}

{% macro duckdb__drop_mv_triggers(triggers) %}
  {% if triggers %}
    {% call statement('drop_mv_triggers', auto_begin=False) -%}
      {{ duckdb__mv_drop_triggers_sql(triggers) }}
    {%- endcall %}
  {% endif %}
{% endmacro %}

{#-- Called by table / incremental / seed before replacing `existing_relation`, which DuckDB
     can't rename while it has triggers. Returns true when it reloaded the table in place;
     otherwise it detached the dependent views. --#}
{% macro duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
  {% if existing_relation is none or not (existing_relation.is_table or existing_relation.is_materialized_view) or not adapter.mv_triggers_may_exist() %}
    {{ return(false) }}
  {% endif %}

  {% set found = duckdb__mv_triggers_for_and_on(existing_relation) %}
  {% if found['for'] or found['on'] %}
    {% do duckdb__mv_ensure_transaction(existing_relation) %}
  {% endif %}
  {% do duckdb__drop_mv_triggers(found['for']) %}

  {% set triggers = found['on'] %}
  {% if not triggers %}{{ return(false) }}{% endif %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}

  {% set old = duckdb__mv_table_definition(existing_relation) %}
  {% set new = duckdb__mv_table_definition(intermediate_relation) %}
  {% set incompatible = [] %}
  {% for name, column in old['columns'].items() %}
    {% set match = new['columns'].get(name) %}
    {% if match is none or (match['data_type'], match['default'], match['nullable'], match['collation']) != (column['data_type'], column['default'], column['nullable'], column['collation']) %}
      {% do incompatible.append(column['name']) %}
    {% endif %}
  {% endfor %}
  {% set layout_configured = adapter.is_ducklake(existing_relation) and (
       config.get('partitioned_by') or config.get('partition_by') or config.get('sorted_by') or config.get('sort_by')) %}

  {#-- DELETE fails while a foreign key references the rows; the rebuild path drops the
       referencing tables first --#}
  {% set fk_dependents = may_be_foreign_key_target(existing_relation) and adapter.foreign_key_dependents(existing_relation) %}

  {#-- A new UNIQUE index has to be built on the current rows (built after the DELETE, the
       deleted rows still count until commit), so it must already hold for them --#}
  {% set index_plan = duckdb__mv_index_plan(existing_relation) %}
  {% set violated = duckdb__mv_violated_unique_indexes(existing_relation, index_plan['create'], old['columns']) %}

  {% if fk_dependents %}
    {% set reason = existing_relation ~ " is referenced by a foreign key, so it can't be reloaded in place" %}
  {% elif incompatible %}
    {% set reason = "The column(s) " ~ (incompatible | sort | join(', ')) ~ " of " ~ existing_relation ~ " were dropped or changed type, collation, default or nullability" %}
  {% elif old['constraints'] != new['constraints'] %}
    {% set reason = "The constraints of " ~ existing_relation ~ " changed" %}
  {% elif layout_configured %}
    {% set reason = existing_relation ~ " configures DuckLake partitioning or sort order, so it is rebuilt rather than reloaded" %}
  {% elif violated %}
    {% set reason = "The current rows of " ~ existing_relation ~ " have duplicates for the new unique index on (" ~ violated[0] | join(', ') ~ "), so it is rebuilt rather than reloaded" %}
  {% else %}
    {% set reason = none %}
  {% endif %}
  {% if reason %}
    {% do duckdb__mv_detach(existing_relation, triggers, reason) %}
    {{ return(false) }}
  {% endif %}

  {{ log("Reloading " ~ existing_relation ~ " in place so its triggers refresh the materialized view(s) " ~ mv_names, info=True) }}
  {% for name, column in new['columns'].items() if name not in old['columns'] %}
    {% call statement('mv_reload_add_column', auto_begin=False) -%}
      alter table {{ existing_relation }} add column {{ adapter.quote(column['name']) }} {{ column['data_type'] }}
      {%- if column['collation'] %} collate {{ column['collation'] }}{% endif %}
      {%- if column['default'] is not none %} default {{ column['default'] }}{% endif %}
    {%- endcall %}
  {% endfor %}
  {#-- After the new columns exist, before the rows are replaced --#}
  {% do duckdb__mv_apply_index_plan(existing_relation, index_plan) %}
  {% call statement('mv_reload_delete', auto_begin=False) -%}
    delete from {{ existing_relation }}
  {%- endcall %}
  {% call statement('mv_reload_insert', auto_begin=False) -%}
    insert into {{ existing_relation }} by name select * from {{ intermediate_relation }}
  {%- endcall %}
  {{ return(true) }}
{% endmacro %}

{#-- For a reload: the dbt-created indexes the model no longer configures ('drop', names) and
     the configured indexes the table lacks ('create', index configs). Indexes dbt didn't
     create (by hand, or in a hook) are left alone; the materialization's create_indexes
     later finds the configured ones and skips them. --#}
{% macro duckdb__mv_index_plan(relation) %}
  {#-- (signature, index config) per configured index; each existing index matches one --#}
  {% set missing = [] %}
  {% for index_dict in config.get('indexes', default=[]) or [] %}
    {% set index_config = adapter.parse_index(index_dict) %}
    {% do missing.append((api.Relation.index_signature(index_config.columns, index_config.unique), index_dict)) %}
  {% endfor %}
  {% set drop = [] %}
  {% for index in duckdb__existing_indexes(relation) %}
    {% set match = missing | selectattr(0, 'equalto', index['signature']) | first %}
    {% if match %}
      {% do missing.remove(match) %}
    {% elif modules.re.fullmatch('[0-9a-f]{32}', index['name']) %}
      {#-- dbt names its indexes with an md5 (see DuckDBIndexConfig.render) --#}
      {% do drop.append(index['name']) %}
    {% endif %}
  {% endfor %}
  {{ return({'drop': drop, 'create': missing | map(attribute=1) | list}) }}
{% endmacro %}

{% macro duckdb__mv_apply_index_plan(relation, plan) %}
  {% for name in plan['drop'] %}
    {% call statement('mv_reload_drop_index', auto_begin=False) -%}
      drop index {{ adapter.quote(relation.database) }}.{{ adapter.quote(relation.schema) }}.{{ adapter.quote(name) }}
    {%- endcall %}
  {% endfor %}
  {% for index_dict in plan['create'] %}
    {% call statement('mv_reload_create_index', auto_begin=False) -%}
      {{ get_create_index_sql(relation, index_dict) }}
    {%- endcall %}
  {% endfor %}
{% endmacro %}

{#-- The column lists of the new UNIQUE indexes in `index_dicts` that the table's current rows
     violate. Only indexes over existing plain columns are checked: on a new column the
     current rows are NULL, which a unique index allows. --#}
{% macro duckdb__mv_violated_unique_indexes(relation, index_dicts, old_columns) %}
  {% set violated = [] %}
  {% for index_dict in index_dicts %}
    {% set index_config = adapter.parse_index(index_dict) %}
    {% set names = [] %}
    {% for c in index_config.columns %}
      {% set name = c | trim %}
      {% if name.startswith('"') and name.endswith('"') %}{% set name = name[1:-1] %}{% endif %}
      {% if modules.re.fullmatch('[A-Za-z_][A-Za-z0-9_]*', name) and name | lower in old_columns %}
        {% do names.append(adapter.quote(old_columns[name | lower]['name'])) %}
      {% endif %}
    {% endfor %}
    {% if index_config.unique and names and names | length == index_config.columns | length %}
      {% call statement('mv_unique_index_check', fetch_result=True, auto_begin=False) %}
        select count(*) from (
          select 1 from {{ relation }}
          where {{ names | join(' is not null and ') }} is not null
          group by {{ names | join(', ') }} having count(*) > 1
        )
      {% endcall %}
      {% if load_result('mv_unique_index_check').table[0][0] > 0 %}
        {% do violated.append(index_config.columns) %}
      {% endif %}
    {% endif %}
  {% endfor %}
  {{ return(violated) }}
{% endmacro %}

{#-- A table's columns, by lowercased name, and its constraints. A new NOT NULL or CHECK on
     an added column shows up as a constraint change. --#}
{% macro duckdb__mv_table_definition(relation) %}
  {% set where %}
    lower(database_name) = lower({{ duckdb__mv_sql_string(relation.database) }})
    and lower(schema_name) = lower({{ duckdb__mv_sql_string(relation.schema) }})
    and lower(table_name) = lower({{ duckdb__mv_sql_string(relation.identifier) }})
  {% endset %}
  {% call statement('mv_table_columns', fetch_result=True, auto_begin=False) %}
    select column_name, data_type, column_default, is_nullable
    from duckdb_columns() where {{ where }}
    order by column_index
  {% endcall %}
  {#-- duckdb_columns() leaves out collations; they're read from the CREATE statement --#}
  {% call statement('mv_table_sql', fetch_result=True, auto_begin=False) %}
    select sql from duckdb_tables() where {{ where }}
  {% endcall %}
  {% set table_sql = load_result('mv_table_sql').table %}
  {% set collations = api.Relation.column_collations(table_sql[0][0] if table_sql | length > 0 else none) %}
  {% set columns = {} %}
  {% for row in load_result('mv_table_columns').table %}
    {% do columns.update({row[0] | lower: {'name': row[0], 'data_type': row[1], 'default': row[2], 'nullable': row[3], 'collation': collations.get(row[0] | lower)}}) %}
  {% endfor %}
  {% call statement('mv_table_constraints', fetch_result=True, auto_begin=False) %}
    {#-- A foreign key's columns keep their order, paired with the referenced columns --#}
    select constraint_type || ' ' || coalesce(expression, '') || ' '
             || case when constraint_type = 'FOREIGN KEY'
                  then lower(constraint_column_names::varchar) || ' references '
                       || lower(coalesce(referenced_table, '')) || lower(referenced_column_names::varchar)
                  else lower(list_sort(constraint_column_names)::varchar) end
    from duckdb_constraints() where {{ where }}
    order by all
  {% endcall %}
  {% set constraints = [] %}
  {% for row in load_result('mv_table_constraints').table %}{% do constraints.append(row[0]) %}{% endfor %}
  {{ return({'columns': columns, 'constraints': constraints}) }}
{% endmacro %}

{#-- Called before table / incremental / seed drop and recreate `relation`, and before
     drop_foreign_key_dependents drops a table that references the one being rebuilt: a drop
     would silently drop its triggers. --#}
{% macro duckdb__mv_prepare_drop(relation, reason=none) %}
  {% if relation is none or not (relation.is_table or relation.is_materialized_view) or not adapter.mv_triggers_may_exist() %}
    {{ return(none) }}
  {% endif %}
  {% set found = duckdb__mv_triggers_for_and_on(relation) %}
  {% if found['for'] or found['on'] %}
    {% do duckdb__mv_ensure_transaction(relation) %}
  {% endif %}
  {% do duckdb__drop_mv_triggers(found['for']) %}
  {% set triggers = found['on'] %}
  {% if triggers %}
    {% do duckdb__mv_detach(relation, triggers, reason or (relation ~ " is rebuilt by dropping and recreating it")) %}
  {% endif %}
{% endmacro %}

{#-- Drops the views' triggers on every upstream, not just `relation`. --#}
{% macro duckdb__mv_detach(relation, triggers, reason) %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}
  {% do exceptions.warn(reason ~ ", so the materialized view(s) " ~ mv_names ~ " can no longer be refreshed by trigger. dbt dropped their triggers: they keep their current rows but stop updating until you rebuild them (dbt run -s <view>).") %}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_sibling_triggers(relation.database, triggers)) %}
{% endmacro %}

{% macro duckdb__mv_check_incremental_strategy(target_relation, strategy) %}
  {% if strategy == 'merge' %}
    {% set triggers = duckdb__get_mv_triggers_on(target_relation) %}
    {% if triggers %}
      {% do exceptions.raise_compiler_error("Can't run incremental_strategy='merge' on " ~ target_relation ~ ": DuckDB doesn't support MERGE INTO a table with triggers, and the materialized view(s) " ~ (triggers | map(attribute='mv_name') | unique | sort | join(', ')) ~ " keep themselves current with triggers on it. Use incremental_strategy='delete+insert' instead.") %}
    {% endif %}
  {% endif %}
{% endmacro %}
