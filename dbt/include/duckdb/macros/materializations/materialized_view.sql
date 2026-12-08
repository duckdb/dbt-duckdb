{#--
  materialized_view: a table kept current by AFTER ... FOR EACH STATEMENT triggers on each
  upstream table, which refresh it inside the writing transaction. Config is in the README.

  Triggers are named dbt_mv:<schema>:<identifier>:<event>:<op>:<version> ('%' and ':' in the
  schema and identifier are percent-encoded). Trigger names are scoped per table, so every
  upstream of a view carries the same names. delete+insert relies on DuckDB firing
  same-event triggers in name order. <version> is '<definition hash>-<settings hash>' (see
  duckdb__mv_desired_state), which is how dbt tells what changed since the last build.

  The materialization follows dbt's materialized view flow
  (global_project/macros/materializations/models/materialized_view.sql), with the dispatched
  macros it calls implemented below:
    - no view yet, --full-refresh, or the relation isn't a materialized view: build it
      (create, or replace by swapping in a new table).
    - get_materialized_view_configuration_changes finds nothing: refresh_materialized_view,
      a no-op, since the triggers keep the view current.
    - it finds changes, and on_configuration_change is
        'apply' (default): alter the view when only the refresh settings changed, by
                           swapping its triggers; rebuild it when the model SQL, its
                           upstreams or its columns changed.
        'continue':        warn and leave the view as it is.
        'fail':            fail the model.
--#}

{% materialization materialized_view, adapter="duckdb", supported_languages=['sql'] %}

  {% do adapter.require_triggers("The materialized_view materialization") %}

  {%- set existing_relation = load_cached_relation(this) -%}
  {#-- dbt lists a table with its own dbt_mv triggers as a materialized_view; DDL treats it as the table it is --#}
  {%- set target_relation = this.incorporate(type='table') -%}
  {%- set mv_relation = this.incorporate(type='materialized_view') -%}
  {%- set intermediate_relation = make_intermediate_relation(target_relation) -%}
  {%- set preexisting_intermediate_relation = load_cached_relation(intermediate_relation) -%}
  {%- set backup_relation_type = 'table' if existing_relation is none or existing_relation.is_materialized_view else existing_relation.type -%}
  {%- set backup_relation = make_backup_relation(target_relation, backup_relation_type) -%}
  {%- set preexisting_backup_relation = load_cached_relation(backup_relation) -%}
  {% set grant_config = config.get('grants') %}

  {%- set state = duckdb__mv_desired_state(target_relation) -%}
  {%- set action = duckdb__mv_choose_action(existing_relation, state) -%}

  {{ drop_relation_if_exists(preexisting_intermediate_relation) }}
  {{ drop_relation_if_exists(preexisting_backup_relation) }}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  -- `BEGIN` happens here:
  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% if action == 'build' %}
    {% do duckdb__mv_build(existing_relation, target_relation, intermediate_relation, backup_relation, state) %}
  {% elif action == 'alter' %}
    {% do duckdb__get_alter_materialized_view_as_sql(target_relation, none, state['sql'], existing_relation, backup_relation, intermediate_relation, state) %}
    {% call noop_statement('main', 'ALTER') %}-- swapped the triggers of {{ target_relation }}{% endcall %}
  {% elif action == 'refresh' %}
    {% call noop_statement('main', 'REFRESH') %}{{ refresh_materialized_view(target_relation) }}{% endcall %}
  {% else %}
    {% call noop_statement('main', 'SKIP') %}-- on_configuration_change='continue' left {{ target_relation }} as it is{% endcall %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {% set should_revoke = should_revoke(existing_relation, full_refresh_mode=(action == 'build')) %}
  {% do apply_grants(target_relation, grant_config, should_revoke=should_revoke) %}
  {% do persist_docs(target_relation, model) %}

  -- `COMMIT` happens here
  {{ adapter.commit() }}

  {{ drop_relation_if_exists(backup_relation) }}

  {% if action in ('build', 'alter') %}
    {% do duckdb__mv_check_merge_conflicts(target_relation, state['upstreams'], state['refresh_strategy'], after_commit=true) %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [mv_relation]}) }}
{% endmaterialization %}

{#-- 'build', 'alter', 'refresh' or 'skip', following dbt's materialized_view_get_build_sql. --#}
{% macro duckdb__mv_choose_action(existing_relation, state) %}
  {% if existing_relation is none or should_full_refresh() or not existing_relation.is_materialized_view %}
    {{ return('build') }}
  {% endif %}
  {% set changes = duckdb__get_materialized_view_configuration_changes(existing_relation, config, state) %}
  {% if changes is none %}
    {{ return('refresh') }}
  {% endif %}
  {% set on_configuration_change = config.get('on_configuration_change') or 'apply' %}
  {% if on_configuration_change == 'apply' %}
    {{ log("materialized_view " ~ existing_relation ~ ": " ~ changes['reasons'] | join('; ') ~ (", rebuilding it" if changes['requires_full_refresh'] else ", swapping its triggers"), info=True) }}
    {{ return('build' if changes['requires_full_refresh'] else 'alter') }}
  {% elif on_configuration_change == 'continue' %}
    {% do exceptions.warn("Configuration changes were identified and `on_configuration_change` was set to `continue` for `" ~ existing_relation.render() ~ "` (" ~ changes['reasons'] | join('; ') ~ ")") %}
    {{ return('skip') }}
  {% elif on_configuration_change == 'fail' %}
    {% do exceptions.raise_fail_fast_error("Configuration changes were identified and `on_configuration_change` was set to `fail` for `" ~ existing_relation.render() ~ "` (" ~ changes['reasons'] | join('; ') ~ ")") %}
  {% else %}
    {% do exceptions.raise_compiler_error("materialized_view: on_configuration_change must be 'apply', 'continue' or 'fail', got '" ~ on_configuration_change ~ "'") %}
  {% endif %}
{% endmacro %}

{#-- Everything the view's triggers are generated from, and the version their names carry:
     '<definition hash>-<settings hash>'. The definition is the model SQL and its upstreams
     (and the trigger SQL format); the settings are refresh, refresh_key, refresh_strategy and
     the keyed upstreams. Bump format_version when the generated trigger SQL changes, so
     existing views are rebuilt. --#}
{% macro duckdb__mv_desired_state(mv_relation) %}
  {%- set format_version = '1' -%}
  {%- set refresh = duckdb__mv_refresh_mode() -%}
  {%- set refresh_key = duckdb__mv_refresh_key(refresh) -%}
  {%- set refresh_strategy = duckdb__mv_refresh_strategy() -%}
  {%- set upstream_info = duckdb__mv_upstream_relations(model, mv_relation) -%}
  {%- set upstreams = upstream_info['relations'] -%}
  {%- set keyed_upstreams = duckdb__mv_keyed_upstreams(mv_relation, upstream_info, refresh, refresh_key) -%}
  {%- set mv_sql = duckdb__mv_strip_sql(compiled_code) -%}
  {%- set upstream_names = upstreams | map('string') | map('lower') | sort | join(',') -%}
  {%- set definition_hash = local_md5(format_version ~ '|' ~ upstream_names ~ '|' ~ mv_sql)[:8] -%}
  {%- set settings_hash = local_md5(refresh ~ '|' ~ refresh_strategy ~ '|' ~ refresh_key | join(',') ~ '|' ~ keyed_upstreams | map('lower') | sort | join(','))[:8] -%}
  {{ return({
    'refresh': refresh,
    'refresh_key': refresh_key,
    'refresh_strategy': refresh_strategy,
    'upstreams': upstreams,
    'keyed_upstreams': keyed_upstreams,
    'sql': mv_sql,
    'definition_hash': definition_hash,
    'settings_hash': settings_hash,
    'version': definition_hash ~ '-' ~ settings_hash,
  }) }}
{% endmacro %}

{#-- dbt's get_materialized_view_configuration_changes for a trigger-maintained view. Returns
     none when the view is up to date, else {'requires_full_refresh': bool, 'reasons': [...]}.
     The view's table needs a rebuild when the model SQL, its upstreams or its columns
     changed, or an upstream lost its triggers; changed refresh settings only need new
     triggers. --#}
{% macro duckdb__get_materialized_view_configuration_changes(existing_relation, new_config, state=none) %}
  {% set state = state or duckdb__mv_desired_state(this.incorporate(type='table')) %}
  {% set triggers = duckdb__get_mv_triggers_for(existing_relation) %}
  {% set full_refresh_reasons = [] %}
  {% set reasons = [] %}

  {% set definitions = [] %}
  {% set settings = [] %}
  {% for t in triggers %}
    {% set version = (t['version'] or '-').split('-') %}
    {% do definitions.append(version[0]) %}
    {% do settings.append(version[1] if version | length > 1 else '') %}
  {% endfor %}
  {% set watched = [] %}
  {% for t in triggers %}{% do watched.append((t['schema_name'] ~ '.' ~ t['table_name']) | lower) %}{% endfor %}
  {% set wanted = [] %}
  {% for u in state['upstreams'] %}{% do wanted.append((u.schema ~ '.' ~ u.identifier) | lower) %}{% endfor %}
  {% set watched = watched | unique | sort | list %}
  {% set wanted = wanted | unique | sort | list %}

  {% if definitions | unique | list != [state['definition_hash']] %}
    {% do full_refresh_reasons.append('the model SQL or its upstreams changed') %}
  {% elif watched != wanted %}
    {% do full_refresh_reasons.append('some upstreams lost their triggers') %}
  {% else %}
    {% set old_columns = [] %}
    {% for c in adapter.get_columns_in_relation(existing_relation) %}{% do old_columns.append((c.name | lower, c.dtype | lower)) %}{% endfor %}
    {% if old_columns != duckdb__mv_query_columns(state['sql']) %}
      {% do full_refresh_reasons.append("the model's columns changed") %}
    {% endif %}
  {% endif %}

  {% set expected = state['upstreams'] | length * duckdb__mv_trigger_events() | length * duckdb__mv_trigger_ops(state['refresh_strategy']) | length %}
  {% if settings | unique | list != [state['settings_hash']] or triggers | length != expected %}
    {% do reasons.append('its refresh settings changed') %}
  {% endif %}

  {% if not full_refresh_reasons and not reasons %}{{ return(none) }}{% endif %}
  {{ return({'requires_full_refresh': full_refresh_reasons | length > 0, 'reasons': full_refresh_reasons + reasons}) }}
{% endmacro %}

{#-- (lowercased name, type) of the columns `sql` returns, as DESCRIBE reports them. --#}
{% macro duckdb__mv_query_columns(sql) %}
  {% call statement('mv_query_columns', fetch_result=True) %}
    select column_name, column_type from (describe select * from (
{{ sql }}
    ) as __dbt_mv_columns)
  {% endcall %}
  {% set columns = [] %}
  {% for row in load_result('mv_query_columns').table %}{% do columns.append((row[0] | lower, row[1] | lower)) %}{% endfor %}
  {{ return(columns) }}
{% endmacro %}

{#-- dbt's refresh_materialized_view: the triggers keep the view current, so there's nothing
     to run. --#}
{% macro duckdb__refresh_materialized_view(relation) %}
  {{ return("-- " ~ relation ~ " is kept current by its triggers") }}
{% endmacro %}

{#-- dbt's get_alter_materialized_view_as_sql, for changes that don't need a rebuild (see
     duckdb__get_materialized_view_configuration_changes): the rows are current, so swap
     the triggers for ones with the new settings. Runs the statements itself, since the
     swap needs checks between them, and returns ''. --#}
{% macro duckdb__get_alter_materialized_view_as_sql(relation, configuration_changes, sql, existing_relation, backup_relation, intermediate_relation, state=none) %}
  {% set state = state or duckdb__mv_desired_state(relation.incorporate(type='table')) %}
  {% set target_relation = relation.incorporate(type='table') %}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(target_relation)) %}
  {% do duckdb__mv_check_merge_conflicts(target_relation, state['upstreams'], state['refresh_strategy']) %}
  {% set columns = adapter.get_columns_in_relation(target_relation) %}
  {% do duckdb__mv_validate_refresh_key(target_relation, columns, state['refresh_key']) %}
  {% do duckdb__mv_create_triggers(target_relation, columns, state) %}
  {{ return('') }}
{% endmacro %}

{#-- Create, or replace by swapping in a new table, in the current transaction. --#}
{% macro duckdb__mv_build(existing_relation, target_relation, intermediate_relation, backup_relation, state) %}
  {#-- A table that other views watch can't be renamed, and becoming a materialized_view
       would chain them --#}
  {% set watchers = duckdb__get_mv_triggers_on(existing_relation) %}
  {% if watchers %}
    {% do exceptions.raise_compiler_error("materialized_view " ~ target_relation ~ ": the materialized view(s) " ~ (watchers | map(attribute='mv_name') | unique | sort | join(', ')) ~ " read " ~ existing_relation ~ ", and a materialized_view can't feed another (chaining isn't supported). Change those views first, or keep this model a table.") %}
  {% endif %}
  {#-- DuckDB won't rename the table while triggers write into it --#}
  {% do duckdb__drop_mv_triggers(duckdb__get_mv_triggers_for(target_relation)) %}
  {% do duckdb__mv_check_merge_conflicts(target_relation, state['upstreams'], state['refresh_strategy']) %}

  {% call statement('main') -%}
    {{- create_table_as(False, intermediate_relation, state['sql']) }}
  {%- endcall %}

  {% if existing_relation is not none %}
    {% set existing_relation = existing_relation.incorporate(type='table') if existing_relation.is_materialized_view else existing_relation %}
    {% do drop_indexes_on_relation(existing_relation) %}
    {{ adapter.rename_relation(existing_relation, backup_relation) }}
  {% endif %}
  {{ adapter.rename_relation(intermediate_relation, target_relation) }}

  {% do create_indexes(target_relation) %}

  {%- set columns = adapter.get_columns_in_relation(target_relation) -%}
  {% do duckdb__mv_validate_refresh_key(target_relation, columns, state['refresh_key']) %}
  {% do duckdb__mv_create_triggers(target_relation, columns, state) %}
{% endmacro %}

{% macro duckdb__mv_create_triggers(target_relation, columns, state) %}
  {% for upstream in state['upstreams'] %}
    {%- set keyed = upstream.render() in state['keyed_upstreams'] -%}
    {% for event in duckdb__mv_trigger_events() %}
      {% for op in duckdb__mv_trigger_ops(state['refresh_strategy']) %}
        {% call statement('create_trigger_' ~ event ~ '_' ~ op) -%}
          {{ duckdb__mv_create_trigger_sql(target_relation, upstream, event, op, state['sql'], columns, state['refresh_key'], keyed, state['version']) }}
        {%- endcall %}
      {% endfor %}
    {% endfor %}
  {% endfor %}
{% endmacro %}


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

{#-- DuckDB 2.0.x fails every write to a table with two same-event MERGE triggers, so refuse a
     second merge view on an upstream. Views built concurrently in one run can't see each
     other's uncommitted triggers, hence the adapter claim. After commit, a conflict means
     another dbt process built one at the same time: the last to commit detaches itself. --#}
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


{#-- A trailing ';' would end the trigger statement the SQL is embedded in --#}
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
          {% elif not (relation.is_table or relation.is_materialized_view) %}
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
when matched and ({% for c in value_cols %}__dbt_mv.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}) is distinct from ({% for c in value_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
  then update set {% for c in value_cols %}{{ c }} = __dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %}
{% endif -%}
{%- else -%}
on false
{% endif -%}
when not matched then insert ({{ all_cols | join(', ') }}) values ({% for c in all_cols %}__dbt_src.{{ c }}{% if not loop.last %}, {% endif %}{% endfor %})
when not matched by source then delete
{%- endmacro %}

{#-- __dbt_mv_present is null for a touched key whose group no longer exists: delete it. --#}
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

{#-- 'for' = the triggers that maintain mv_relation (on its upstreams); 'on' = the triggers on
     a table that refresh other views. --#}
{% macro duckdb__get_mv_triggers_for(mv_relation) %}
  {% if mv_relation is none or not adapter.supports_triggers() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(mv_relation.database, duckdb__mv_triggers_for_where(mv_relation))) }}
{% endmacro %}

{#-- Also matches pre-release names (dbt_mv__<schema>__<identifier>__<event>) so a rebuild
     drops them. --#}
{% macro duckdb__mv_triggers_for_where(mv_relation) %}
  {% set legacy = [] %}
  {% for event in duckdb__mv_trigger_events() %}
    {% do legacy.append(duckdb__mv_sql_string('dbt_mv__' ~ mv_relation.schema ~ '__' ~ mv_relation.identifier ~ '__' ~ event)) %}
  {% endfor %}
  {{ return("(starts_with(trigger_name, " ~ duckdb__mv_sql_string(duckdb__mv_trigger_prefix(mv_relation))
            ~ ") or trigger_name in (" ~ legacy | join(', ') ~ "))") }}
{% endmacro %}

{% macro duckdb__get_mv_triggers_on(relation) %}
  {% if relation is none or not adapter.supports_triggers() %}{{ return([]) }}{% endif %}
  {{ return(duckdb__mv_query_triggers(relation.database, duckdb__mv_triggers_on_where(relation))) }}
{% endmacro %}

{% macro duckdb__mv_triggers_on_where(relation) %}
  {{ return("(lower(schema_name) = lower(" ~ duckdb__mv_sql_string(relation.schema) ~ ")"
            ~ " and lower(table_name) = lower(" ~ duckdb__mv_sql_string(relation.identifier) ~ ")"
            ~ " and starts_with(trigger_name, 'dbt_mv:'))") }}
{% endmacro %}

{#-- Both in one query, for the rebuild paths. --#}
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

{% macro duckdb__get_mv_sibling_triggers(database, triggers) %}
  {% if not triggers %}{{ return([]) }}{% endif %}
  {% set conditions = [] %}
  {% for prefix in triggers | map(attribute='prefix') | unique %}
    {% do conditions.append("starts_with(trigger_name, " ~ duckdb__mv_sql_string(prefix) ~ ")") %}
  {% endfor %}
  {{ return(duckdb__mv_query_triggers(database, "(" ~ conditions | join(" or ") ~ ")")) }}
{% endmacro %}

{#-- SQL that's true when the table named by these column expressions has its own dbt_mv
     triggers, i.e. is a materialized_view. Matches duckdb__mv_trigger_prefix. Qualify the
     columns: duckdb_triggers() has database_name, schema_name and table_name too. --#}
{% macro duckdb__mv_is_materialized_view_sql(database_col, schema_col, table_col) -%}
  exists (
    select 1 from duckdb_triggers() __dbt_mv_t
    where __dbt_mv_t.database_name = {{ database_col }}
      and starts_with(__dbt_mv_t.trigger_name,
        'dbt_mv:' || replace(replace({{ schema_col }}, '%', '%25'), ':', '%3A')
        || ':' || replace(replace({{ table_col }}, '%', '%25'), ':', '%3A') || ':')
  )
{%- endmacro %}

{% macro duckdb__mv_sql_string(value) %}
  {{ return("'" ~ (value | replace("'", "''")) ~ "'") }}
{% endmacro %}

{#-- Legacy-named rows carry none for the fields parsed from the name. --#}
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
    {#-- Names from before the version field have 5 parts; their version is none --#}
    {% if parts | length in (5, 6) and parts[0] == 'dbt_mv' %}
      {% set mv_schema = duckdb__mv_decode_name_part(parts[1]) %}
      {% set mv_identifier = duckdb__mv_decode_name_part(parts[2]) %}
      {% do item.update({
        'prefix': parts[:3] | join(':') ~ ':',
        'mv_schema': mv_schema,
        'mv_identifier': mv_identifier,
        'mv_name': mv_schema ~ '.' ~ mv_identifier,
        'event': parts[3],
        'op': parts[4],
        'version': parts[5] if parts | length == 6 else none,
      }) %}
    {% else %}
      {% do item.update({'prefix': none, 'mv_schema': none, 'mv_identifier': none, 'mv_name': row['trigger_name'], 'event': none, 'op': none, 'version': none}) %}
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
  Called by table / incremental / seed before replacing `existing_relation` with
  `intermediate_relation`. DuckDB refuses to rename a table with triggers, and dropping it
  drops them. So when materialized views watch `existing_relation`, keep the table and its
  triggers and reload the rows in place: add any new columns, DELETE, then INSERT BY NAME.
  Both writes fire the triggers. Returns true when it did (the caller then skips its swap);
  otherwise it detached the dependent views, because an existing column was dropped or
  retyped, or the constraints or DuckLake layout changed, none of which a reload carries over.
--#}
{% macro duckdb__mv_prepare_replace(existing_relation, intermediate_relation) %}
  {% if existing_relation is none or not (existing_relation.is_table or existing_relation.is_materialized_view) or not adapter.supports_triggers() %}
    {{ return(false) }}
  {% endif %}

  {% set found = duckdb__mv_triggers_for_and_on(existing_relation) %}
  {% do duckdb__drop_mv_triggers(found['for']) %}

  {% set triggers = found['on'] %}
  {% if not triggers %}{{ return(false) }}{% endif %}
  {% set mv_names = triggers | map(attribute='mv_name') | unique | sort | join(', ') %}

  {% set old = duckdb__mv_table_definition(existing_relation) %}
  {% set new = duckdb__mv_table_definition(intermediate_relation) %}
  {% set incompatible = [] %}
  {% for name, column in old['columns'].items() %}
    {% set match = new['columns'].get(name) %}
    {% if match is none or (match['data_type'], match['default'], match['nullable']) != (column['data_type'], column['default'], column['nullable']) %}
      {% do incompatible.append(column['name']) %}
    {% endif %}
  {% endfor %}
  {% set layout_configured = adapter.is_ducklake(existing_relation) and (
       config.get('partitioned_by') or config.get('partition_by') or config.get('sorted_by') or config.get('sort_by')) %}

  {% if incompatible %}
    {% set reason = "The column(s) " ~ (incompatible | sort | join(', ')) ~ " of " ~ existing_relation ~ " were dropped or changed type, default or nullability" %}
  {% elif old['constraints'] != new['constraints'] %}
    {% set reason = "The constraints of " ~ existing_relation ~ " changed" %}
  {% elif layout_configured %}
    {% set reason = existing_relation ~ " configures DuckLake partitioning or sort order, so it is rebuilt rather than reloaded" %}
  {% else %}
    {% set reason = none %}
  {% endif %}
  {% if reason %}
    {% do duckdb__mv_detach(existing_relation, triggers, reason) %}
    {{ return(false) }}
  {% endif %}

  {{ log("Reloading " ~ existing_relation ~ " in place so its triggers refresh the materialized view(s) " ~ mv_names, info=True) }}
  {% for name, column in new['columns'].items() if name not in old['columns'] %}
    {% call statement('mv_reload_add_column') -%}
      alter table {{ existing_relation }} add column {{ adapter.quote(column['name']) }} {{ column['data_type'] }}
      {%- if column['default'] is not none %} default {{ column['default'] }}{% endif %}
    {%- endcall %}
  {% endfor %}
  {% call statement('mv_reload_delete') -%}
    delete from {{ existing_relation }}
  {%- endcall %}
  {% call statement('mv_reload_insert') -%}
    insert into {{ existing_relation }} by name select * from {{ intermediate_relation }}
  {%- endcall %}
  {{ return(true) }}
{% endmacro %}

{#-- A table's columns, by lowercased name, and its constraints. A new NOT NULL or CHECK on
     an added column shows up as a constraint change. --#}
{% macro duckdb__mv_table_definition(relation) %}
  {% set where %}
    lower(database_name) = lower({{ duckdb__mv_sql_string(relation.database) }})
    and lower(schema_name) = lower({{ duckdb__mv_sql_string(relation.schema) }})
    and lower(table_name) = lower({{ duckdb__mv_sql_string(relation.identifier) }})
  {% endset %}
  {% call statement('mv_table_columns', fetch_result=True) %}
    select column_name, data_type, column_default, is_nullable
    from duckdb_columns() where {{ where }}
    order by column_index
  {% endcall %}
  {% set columns = {} %}
  {% for row in load_result('mv_table_columns').table %}
    {% do columns.update({row[0] | lower: {'name': row[0], 'data_type': row[1], 'default': row[2], 'nullable': row[3]}}) %}
  {% endfor %}
  {% call statement('mv_table_constraints', fetch_result=True) %}
    select constraint_type || ' ' || coalesce(expression, '') || ' '
             || lower(list_sort(constraint_column_names)::varchar)
    from duckdb_constraints() where {{ where }}
    order by all
  {% endcall %}
  {% set constraints = [] %}
  {% for row in load_result('mv_table_constraints').table %}{% do constraints.append(row[0]) %}{% endfor %}
  {{ return({'columns': columns, 'constraints': constraints}) }}
{% endmacro %}

{#-- Called before table / incremental drop and recreate `relation` when a reload in place
     isn't possible (see duckdb__mv_prepare_replace). The drop would silently drop the
     triggers of the views that watch it, and those of the view it maintains itself. --#}
{% macro duckdb__mv_prepare_drop(relation) %}
  {% if relation is none or not (relation.is_table or relation.is_materialized_view) or not adapter.supports_triggers() %}
    {{ return(none) }}
  {% endif %}
  {% set found = duckdb__mv_triggers_for_and_on(relation) %}
  {% do duckdb__drop_mv_triggers(found['for']) %}
  {% set triggers = found['on'] %}
  {% if triggers %}
    {% do duckdb__mv_detach(relation, triggers, relation ~ " is rebuilt by dropping and recreating it") %}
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
