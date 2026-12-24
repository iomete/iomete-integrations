{% macro get_insert_sql(source_relation, target_relation, insert_clause) %}

    {%- set dest_columns = adapter.get_columns_in_relation(target_relation) | map(attribute='quoted') | list -%}
    {%- set source_columns = adapter.get_columns_in_relation(source_relation) | map(attribute='quoted') | list -%}
    {%- do dbt_iomete_validate_no_removed_columns(target_relation, dest_columns, source_columns) -%}

    {%- set select_columns = [] -%}
    {%- for col in dest_columns -%}
        {%- do select_columns.append(col if adapter.match_column(col, source_columns) else 'NULL AS ' ~ col) -%}
    {%- endfor %}

    {{ insert_clause }} {{ target_relation }} ({{ dest_columns | join(', ') }})
    select {{ select_columns | join(', ') }}
    from {{ source_relation.include(database=false, schema=false) }}

{% endmacro %}


{% macro get_insert_overwrite_sql(source_relation, target_relation) %}
    {{ get_insert_sql(source_relation, target_relation, 'insert overwrite') }}
{% endmacro %}


{% macro get_insert_into_sql(source_relation, target_relation) %}
    {{ get_insert_sql(source_relation, target_relation, 'insert into table') }}
{% endmacro %}


{% macro get_delete_by_unique_key_sql(source_relation, target_relation, unique_key, incremental_predicates) %}

    {%- set unique_key_columns = unique_key if unique_key is sequence and unique_key is not mapping and unique_key is not string else [unique_key] -%}
    {%- set key_conditions = [] -%}
    {%- for key in unique_key_columns -%}
        {#-- <=> so a NULL key matches the same NULL key #}
        {%- do key_conditions.append('DBT_INTERNAL_DEST.' ~ key ~ ' <=> DBT_INTERNAL_SOURCE.' ~ key) -%}
    {%- endfor -%}

    delete from {{ target_relation }} as DBT_INTERNAL_DEST
    where exists (
        select 1 from {{ source_relation }} as DBT_INTERNAL_SOURCE
        where {{ key_conditions | join(' and ') }}
    )
    {%- for predicate in ([] if incremental_predicates is none else incremental_predicates) %}
        and {{ predicate }}
    {%- endfor %}

{% endmacro %}


{% macro iomete__get_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) %}
  {%- set predicates = [] if incremental_predicates is none else [] + incremental_predicates -%}
  {%- set source_columns = adapter.get_columns_in_relation(source) | map(attribute='quoted') | list -%}
  {%- set dest_columns = adapter.get_columns_in_relation(target) -%}
  {%- do dbt_iomete_validate_no_removed_columns(target, dest_columns | map(attribute='quoted') | list, source_columns) -%}
  {%- set merge_update_columns = config.get('merge_update_columns') -%}
  {%- set merge_exclude_columns = config.get('merge_exclude_columns') -%}
  {%- set all_update_columns = get_merge_update_columns(merge_update_columns, merge_exclude_columns, dest_columns) -%}

  {%- set update_columns = [] -%}
  {%- set lower_source_columns = source_columns | map('lower') | list -%}
  {%- for column_name in all_update_columns -%}
    {#-- keep a merge_update_columns name in the wrong case, so that Spark fails the run instead of dbt skipping the column --#}
    {% if column_name | lower in lower_source_columns and (merge_update_columns or adapter.match_column(column_name, source_columns)) %}
      {% do update_columns.append(column_name) %}
    {% endif %}
  {%- endfor -%}

  {%- set insert_columns = [] -%}
  {%- for col in dest_columns -%}
    {% if adapter.match_column(col.quoted, source_columns) %}
      {% do insert_columns.append(col.quoted) %}
    {% endif %}
  {%- endfor -%}

  {% if unique_key %}
      {% if unique_key is sequence and unique_key is not mapping and unique_key is not string %}
          {% for key in unique_key %}
              {% set this_key_match %}
                  DBT_INTERNAL_SOURCE.{{ key }} = DBT_INTERNAL_DEST.{{ key }}
              {% endset %}
              {% do predicates.append(this_key_match) %}
          {% endfor %}
      {% else %}
          {% set unique_key_match %}
              DBT_INTERNAL_SOURCE.{{ unique_key }} = DBT_INTERNAL_DEST.{{ unique_key }}
          {% endset %}
          {% do predicates.append(unique_key_match) %}
      {% endif %}
  {% else %}
      {% do predicates.append('FALSE') %}
  {% endif %}

  {{ sql_header if sql_header is not none }}

  merge into {{ target }} as DBT_INTERNAL_DEST
      using {{ source }} as DBT_INTERNAL_SOURCE
      on {{ predicates | join(' and ') }}

      {% if update_columns -%}
      when matched then update set
        {%- for column_name in update_columns %}
            {{ column_name }} = DBT_INTERNAL_SOURCE.{{ column_name }}
            {%- if not loop.last %}, {%- endif %}
        {%- endfor %}
      {%- endif %}

      when not matched then insert
        {% if insert_columns -%}
          ({{ insert_columns | join(', ') }}) values (
            {%- for column_name in insert_columns %}
              DBT_INTERNAL_SOURCE.{{ column_name }}{% if not loop.last %}, {% endif %}
            {%- endfor %}
          )
        {%- else %} * {% endif %}
{% endmacro %}


{% macro dbt_iomete_get_incremental_sql(strategy, source, target, unique_key, incremental_predicates) %}
  {%- if strategy == 'append' -%}
    {#-- insert new records into existing table, without updating or overwriting #}
    {{ get_insert_into_sql(source, target) }}
  {%- elif strategy == 'insert_overwrite' -%}
    {#-- one atomic Iceberg overwrite: the partitions in the result, or the whole table #}
    {{ get_insert_overwrite_sql(source, target) }}
  {%- elif strategy == 'merge' -%}
  {#-- merge all columns with iceberg table - schema changes are handled for us #}
    {{ get_merge_sql(target, source, unique_key, dest_columns=none, incremental_predicates=incremental_predicates) }}
  {%- elif strategy == 'delete+insert' -%}
    {%- set statements = [] -%}
    {%- if unique_key -%}
      {%- do statements.append(get_delete_by_unique_key_sql(source, target, unique_key, incremental_predicates)) -%}
    {%- endif -%}
    {%- do statements.append(get_insert_into_sql(source, target)) -%}
    {%- do return(statements) -%}
  {%- else -%}
    {% set no_sql_for_strategy_msg -%}
      No known SQL for the incremental strategy provided: {{ strategy }}
    {%- endset %}
    {%- do exceptions.raise_compiler_error(no_sql_for_strategy_msg) -%}
  {%- endif -%}

{% endmacro %}
