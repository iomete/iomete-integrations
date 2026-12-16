{% macro dbt_iomete_validate_get_file_format(raw_file_format) %}
  {#-- Validate the file format #}

  {% set accepted_formats = ['csv', 'json', 'jdbc', 'parquet', 'orc', 'iceberg'] %}

  {% set invalid_file_format_msg -%}
    Invalid file format provided: {{ raw_file_format }}
    Expected one of: {{ accepted_formats | join(', ') }}
  {%- endset %}

  {% if raw_file_format not in accepted_formats %}
    {% do exceptions.raise_compiler_error(invalid_file_format_msg) %}
  {% endif %}

  {% do return(raw_file_format) %}
{% endmacro %}


{% macro dbt_iomete_validate_get_incremental_strategy(raw_strategy, file_format) %}
  {#-- Validate the incremental strategy #}

  {# TODO: https://linear.app/iomete/issue/PRO-236/add-parquet-csv-json-orc-text-file-format-support #}
  {% set invalid_file_format_msg -%}
    Invalid incremental file format provided: {{ file_format }}
    We only support 'iceberg' file format
  {%- endset %}

  {% set invalid_strategy_msg -%}
    Invalid incremental strategy provided: {{ raw_strategy }}
    Expected one of: 'append', 'merge', 'delete+insert', 'insert_overwrite'
  {%- endset %}

  {% set is_iceberg_file_format = file_format is not defined or file_format == 'iceberg' %}

  {% if not is_iceberg_file_format %}
    {% do exceptions.raise_compiler_error(invalid_file_format_msg) %}
  {% endif %}

  {% if raw_strategy not in ['append', 'merge', 'insert_overwrite', 'delete+insert'] %}
    {% do exceptions.raise_compiler_error(invalid_strategy_msg) %}
  {% endif %}

  {% do return(raw_strategy) %}
{% endmacro %}


{% macro dbt_iomete_validate_no_removed_columns(target_relation, dest_columns, source_columns) %}
  {%- set on_schema_change = incremental_validate_on_schema_change(config.get('on_schema_change'), default='ignore') -%}
  {% if on_schema_change == 'ignore' %}
    {%- set source_names = source_columns | map('lower') | list -%}
    {%- set missing_columns = [] -%}
    {%- for column in dest_columns if column | lower not in source_names -%}
      {%- do missing_columns.append(column | replace('`', '')) -%}
    {%- endfor -%}

    {% if missing_columns %}
      {% do exceptions.raise_compiler_error(
          "Incremental model " ~ model['name'] ~ " is missing columns that exist in " ~ target_relation ~ ": "
          ~ missing_columns | join(', ') ~ ". on_schema_change is 'ignore', which does not allow removing columns. "
          ~ "Use 'append_new_columns' to keep them (new rows get NULL), 'sync_all_columns' to drop them, "
          ~ "or run with --full-refresh."
      ) %}
    {% endif %}
  {% endif %}
{% endmacro %}
