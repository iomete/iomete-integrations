{% macro iomete__snapshot_hash_arguments(args) -%}
    md5({%- for arg in args -%}
        coalesce(cast({{ arg }} as string ), '')
        {% if not loop.last %} || '|' || {% endif %}
    {%- endfor -%})
{%- endmacro %}


{% macro iomete__snapshot_string_as_time(timestamp) -%}
    {%- set result = "to_timestamp('" ~ timestamp ~ "')" -%}
    {{ return(result) }}
{%- endmacro %}


{% macro iomete__snapshot_check_column_exists(column_name, existing_columns) -%}
    {{ return(adapter.match_column(column_name, existing_columns) is not none) }}
{%- endmacro %}


{% macro iomete__snapshot_merge_sql(target, source, insert_cols) -%}
    {%- set columns = config.get("snapshot_table_column_names") or get_snapshot_table_column_names() -%}
    {%- set target_cols = adapter.get_columns_in_relation(target) | map(attribute='quoted') | list -%}
    {%- set is_deleted_col = adapter.match_column(adapter.quote(columns.dbt_is_deleted), target_cols) -%}

    merge into {{ target }} as DBT_INTERNAL_DEST
    using {{ source }} as DBT_INTERNAL_SOURCE
    on DBT_INTERNAL_SOURCE.{{ columns.dbt_scd_id }} = DBT_INTERNAL_DEST.{{ columns.dbt_scd_id }}
    when matched
     {% if config.get("dbt_valid_to_current") %}
       and ( DBT_INTERNAL_DEST.{{ columns.dbt_valid_to }} = {{ config.get('dbt_valid_to_current') }} or
             DBT_INTERNAL_DEST.{{ columns.dbt_valid_to }} is null )
     {% else %}
       and DBT_INTERNAL_DEST.{{ columns.dbt_valid_to }} is null
     {% endif %}
     and DBT_INTERNAL_SOURCE.dbt_change_type in ('update', 'delete')
        then update
        set {{ columns.dbt_valid_to }} = DBT_INTERNAL_SOURCE.{{ columns.dbt_valid_to }}

    when not matched
     and DBT_INTERNAL_SOURCE.dbt_change_type = 'insert'
        then insert ({{ target_cols | join(', ') }})
        values (
          {%- for col in target_cols %}
            {%- if adapter.match_column(col, insert_cols) %}
            DBT_INTERNAL_SOURCE.{{ col }}
            {%- elif col == is_deleted_col %}
            {#-- with NULL, dbt would miss this row's deletion if hard_deletes goes back to new_record --#}
            'False'
            {%- else %}
            NULL
            {%- endif %}{{ ',' if not loop.last }}
          {%- endfor %}
        )
    ;
{% endmacro %}


{#-- dbt copies a value into a deletion record only when the column names match exactly --#}
{% macro iomete_use_target_column_names(sql, target_relation) %}
    {%- set target_names = adapter.get_columns_in_relation(target_relation) | map(attribute='name') | list -%}
    {%- set select_columns = [] -%}
    {%- set renamed_columns = [] -%}
    {%- for name in get_columns_in_query(sql) -%}
        {%- set target_name = adapter.match_column(name, target_names) or name -%}
        {%- do select_columns.append(adapter.quote(name) ~ ' as ' ~ adapter.quote(target_name)) -%}
        {%- if name != target_name -%}
            {%- do renamed_columns.append(name) -%}
        {%- endif -%}
    {%- endfor -%}

    {%- if not renamed_columns -%}
        {{ return(sql) }}
    {%- endif -%}

    {%- set renamed_sql %}
        select {{ select_columns | join(', ') }} from (
            {{ sql }}
        ) subq
    {%- endset -%}

    {{ return(renamed_sql) }}
{% endmacro %}


{% macro iomete_build_snapshot_staging_table(strategy, sql, target_relation) %}
    {%- set tmp_relation = make_temp_relation(target_relation).incorporate(type='view') -%}

    {% set source_sql = iomete_use_target_column_names(sql, target_relation) if strategy.hard_deletes == 'new_record' else sql %}
    {% set select = snapshot_staging_table(strategy, source_sql, target_relation) %}

    {% call statement('build_snapshot_staging_relation') %}
        {{ create_table_as(True, tmp_relation, select) }}
    {% endcall %}

    {% do return(tmp_relation) %}
{% endmacro %}


{% macro iomete__post_snapshot(staging_relation) %}
    {% do adapter.drop_relation(staging_relation) %}
{% endmacro %}


{% macro iomete__create_columns(relation, columns) %}
    {% if columns|length > 0 %}
    {% call statement() %}
      alter table {{ relation }} add columns (
        {% for column in columns %}
          `{{ column.name }}` {{ column.data_type }} {{- ',' if not loop.last -}}
        {% endfor %}
      );
    {% endcall %}
    {% endif %}
{% endmacro %}


{% materialization snapshot, adapter='iomete' %}
  {#-- Use the context config, not model['config']: the dict lacks snapshot_table_column_names (dbt 1.9+) --#}

  {%- set target_table = model.get('alias', model.get('name')) -%}

  {%- set strategy_name = config.get('strategy') -%}
  {%- set unique_key = config.get('unique_key') %}
  {%- set file_format = config.get('file_format') or 'iceberg' -%}

  {% set target_relation_exists, target_relation = get_or_create_relation(
          database=model.database,
          schema=model.schema,
          identifier=target_table,
          type='table') -%}

  {%- if file_format not in ['iceberg'] -%}
    {% set invalid_format_msg -%}
      Invalid file format: {{ file_format }}
      Snapshot functionality requires file_format be set to 'iceberg'
    {%- endset %}
    {% do exceptions.raise_compiler_error(invalid_format_msg) %}
  {% endif %}

  {%- if target_relation_exists -%}
    {%- if adapter.get_provider(target_relation) not in ['iceberg'] -%}
      {% set invalid_format_msg -%}
        The existing table {{ model.database }}.{{ model.schema }}.{{ target_table }} is in another format than 'iceberg'
      {%- endset %}
      {% do exceptions.raise_compiler_error(invalid_format_msg) %}
    {% endif %}
  {% endif %}

  {%- if not target_relation.is_table -%}
    {% do exceptions.relation_wrong_type(target_relation, 'table') %}
  {%- endif -%}

  {{ run_hooks(pre_hooks, inside_transaction=False) }}

  {{ run_hooks(pre_hooks, inside_transaction=True) }}

  {% set strategy_macro = strategy_dispatch(strategy_name) %}
  {% set strategy = strategy_macro(model, "snapshotted_data", "source_data", model['config'], target_relation_exists) %}

  {% if not target_relation_exists %}

      {% set build_sql = build_snapshot_table(strategy, model['compiled_code']) %}
      {% set final_sql = create_table_as(False, target_relation, build_sql) %}

  {% else %}

      {% set columns = config.get("snapshot_table_column_names") or get_snapshot_table_column_names() %}

      {{ adapter.assert_valid_snapshot_target_given_strategy(target_relation, columns, strategy) }}

      {% set staging_table = iomete_build_snapshot_staging_table(strategy, sql, target_relation) %}

      -- this may no-op if the database does not require column expansion
      {% do adapter.expand_target_column_types(from_relation=staging_table,
                                               to_relation=target_relation) %}

      {% set remove_columns = ['dbt_change_type', 'dbt_unique_key'] %}
      {#-- a list unique_key (dbt 1.9+) stages one dbt_unique_key_<n> column per key --#}
      {% if unique_key | is_list %}
          {% for key in strategy.unique_key %}
              {% do remove_columns.append('dbt_unique_key_' + loop.index|string) %}
          {% endfor %}
      {% endif %}

      {% set missing_columns = adapter.get_missing_columns(staging_table, target_relation)
                                   | rejectattr('name', 'in', remove_columns)
                                   | list %}

      {% do create_columns(target_relation, missing_columns) %}

      {% set quoted_source_columns = adapter.get_columns_in_relation(staging_table)
                                   | rejectattr('name', 'in', remove_columns)
                                   | map(attribute='quoted')
                                   | list %}

      {% set final_sql = snapshot_merge_sql(
            target = target_relation,
            source = staging_table,
            insert_cols = quoted_source_columns
         )
      %}

  {% endif %}

  {% call statement('main') %}
      {{ final_sql }}
  {% endcall %}

  {% do persist_docs(target_relation, model) %}

  {{ run_hooks(post_hooks, inside_transaction=True) }}

  {{ adapter.commit() }}

  {% if staging_table is defined %}
      {% do post_snapshot(staging_table) %}
  {% endif %}

  {{ run_hooks(post_hooks, inside_transaction=False) }}

  {{ return({'relations': [target_relation]}) }}

{% endmaterialization %}
