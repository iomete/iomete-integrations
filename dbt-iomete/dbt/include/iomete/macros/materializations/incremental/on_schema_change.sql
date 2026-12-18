{% macro iomete__sync_column_schemas(on_schema_change, target_relation, schema_changes_dict) %}

  {%- set new_target_types = schema_changes_dict['new_target_types'] | list -%}
  {%- set add_to_target_arr = [] -%}
  {%- set renamed_target_names = [] -%}
  {#-- dbt-core matches names case-sensitively; Spark resolves them case-insensitively --#}
  {%- for source_column in schema_changes_dict['source_not_in_target'] -%}
    {%- set target_matches = [] -%}
    {%- for column in schema_changes_dict['target_not_in_source'] if column.name | lower == source_column.name | lower -%}
      {%- do target_matches.append(column) -%}
    {%- endfor -%}
    {%- if target_matches -%}
      {%- set target_column = target_matches[0] -%}
      {%- do renamed_target_names.append(target_column.name) -%}
      {%- if source_column.expanded_data_type != target_column.expanded_data_type and not source_column.can_expand_to(other_column=target_column) -%}
        {%- do new_target_types.append({'column_name': target_column.name, 'new_type': source_column.expanded_data_type}) -%}
      {%- endif -%}
    {%- else -%}
      {%- do add_to_target_arr.append(source_column) -%}
    {%- endif -%}
  {%- endfor -%}
  {%- set remove_from_target_arr = schema_changes_dict['target_not_in_source'] | rejectattr('name', 'in', renamed_target_names) | list -%}

  {%- if on_schema_change == 'sync_all_columns' -%}
    {#-- Spark 4 applies a multi-column ALTER as one Iceberg commit, so a refused change leaves the table unchanged --#}
    {%- if new_target_types | length > 1 and adapter.spark_major_version() >= 4 -%}
      {%- set sql -%}
        alter table {{ target_relation }} alter column
        {%- for ntt in new_target_types %} {{ adapter.quote(ntt['column_name']) }} type {{ ntt['new_type'] }}{{ ',' if not loop.last }}{% endfor %}
      {%- endset -%}
      {%- do run_query(sql) -%}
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
