{% macro iomete__check_for_schema_changes(source_relation, target_relation) %}

  {%- set target_columns = adapter.get_columns_in_relation(target_relation) -%}
  {%- set target_names = target_columns | map(attribute='name') | list -%}

  {#-- the target's spelling of a matching name lets dbt's exact comparisons pair the two columns --#}
  {%- set source_columns = [] -%}
  {%- for column in adapter.get_columns_in_relation(source_relation) -%}
    {%- do source_columns.append(api.Column(adapter.match_column(column.name, target_names) or column.name, column.dtype)) -%}
  {%- endfor -%}

  {%- set source_not_in_target = diff_columns(source_columns, target_columns) -%}
  {%- set target_not_in_source = diff_columns(target_columns, source_columns) -%}
  {%- set new_target_types = diff_column_data_types(source_columns, target_columns) -%}

  {%- set changes_dict = {
    'schema_changed': (source_not_in_target or target_not_in_source or new_target_types) | length > 0,
    'source_not_in_target': source_not_in_target,
    'target_not_in_source': target_not_in_source,
    'source_columns': source_columns,
    'target_columns': target_columns,
    'new_target_types': new_target_types
  } -%}

  {% set msg %}
    In {{ target_relation }}:
        Schema changed: {{ changes_dict['schema_changed'] }}
        Source columns not in target: {{ source_not_in_target }}
        Target columns not in source: {{ target_not_in_source }}
        New column types: {{ new_target_types }}
  {% endset %}

  {% do log(msg) %}

  {{ return(changes_dict) }}

{% endmacro %}


{% macro iomete__sync_column_schemas(on_schema_change, target_relation, schema_changes_dict) %}

  {%- set add_to_target_arr = schema_changes_dict['source_not_in_target'] -%}
  {%- set remove_from_target_arr = schema_changes_dict['target_not_in_source'] -%}
  {%- set new_target_types = schema_changes_dict['new_target_types'] -%}

  {%- if on_schema_change == 'sync_all_columns' -%}
    {#-- Spark 4 applies a multi-column ALTER as one Iceberg commit, so a refused change leaves the table unchanged --#}
    {%- if new_target_types | length > 1 and adapter.spark_major_version() >= 4 -%}
      {%- do alter_column_types(target_relation, new_target_types) -%}
    {%- else -%}
      {%- for ntt in new_target_types -%}
        {%- do alter_column_type(target_relation, ntt['column_name'], ntt['new_type']) -%}
      {%- endfor -%}
    {%- endif -%}
  {%- endif -%}

  {%- if add_to_target_arr -%}
    {%- do alter_relation_add_remove_columns(target_relation, add_to_target_arr, none) -%}
  {%- endif -%}

  {%- if on_schema_change == 'sync_all_columns' and remove_from_target_arr -%}
    {%- do alter_relation_add_remove_columns(target_relation, none, remove_from_target_arr) -%}
  {%- endif -%}

  {% set schema_change_message %}
    In {{ target_relation }}:
        Schema change approach: {{ on_schema_change }}
        Columns added: {{ add_to_target_arr }}
        Columns removed: {{ remove_from_target_arr }}
        Data types changed: {{ new_target_types }}
  {% endset %}

  {% do log(schema_change_message) %}

{% endmacro %}
