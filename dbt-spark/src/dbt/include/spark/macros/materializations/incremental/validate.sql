{% macro dbt_spark_validate_get_file_format(raw_file_format) %}
  {#-- Validate the file format #}

  {% set accepted_formats = ['text', 'csv', 'json', 'jdbc', 'parquet', 'orc', 'hive', 'delta', 'iceberg', 'libsvm', 'hudi'] %}

  {% set invalid_file_format_msg -%}
    Invalid file format provided: {{ raw_file_format }}
    Expected one of: {{ accepted_formats | join(', ') }}
  {%- endset %}

  {% if raw_file_format not in accepted_formats %}
    {% do exceptions.raise_compiler_error(invalid_file_format_msg) %}
  {% endif %}

  {% do return(raw_file_format) %}
{% endmacro %}


{% macro dbt_spark_validate_get_incremental_strategy(raw_strategy, file_format) %}
  {#-- Validate the incremental strategy #}

  {% set invalid_strategy_msg -%}
    Invalid incremental strategy provided: {{ raw_strategy }}
    Expected one of: 'append', 'merge', 'insert_overwrite', 'microbatch'
  {%- endset %}

  {% set invalid_merge_msg -%}
    Invalid incremental strategy provided: {{ raw_strategy }}
    You can only choose this strategy when file_format is set to 'delta' or 'iceberg' or 'hudi'
  {%- endset %}

  {% set invalid_insert_overwrite_endpoint_msg -%}
    Invalid incremental strategy provided: {{ raw_strategy }}
    You cannot use this strategy when connecting via endpoint
    Use the 'append' or 'merge' strategy instead
  {%- endset %}

  {% if raw_strategy not in ['append', 'merge', 'insert_overwrite', 'microbatch'] %}
    {% do exceptions.raise_compiler_error(invalid_strategy_msg) %}
  {%-else %}
    {% if raw_strategy == 'merge' and file_format not in ['delta', 'iceberg', 'hudi'] %}
      {% do exceptions.raise_compiler_error(invalid_merge_msg) %}
    {% endif %}
    {% if raw_strategy in ['insert_overwrite', 'microbatch'] and target.endpoint %}
      {% do exceptions.raise_compiler_error(invalid_insert_overwrite_endpoint_msg) %}
    {% endif %}
  {% endif %}

  {% do return(raw_strategy) %}
{% endmacro %}


{% macro dbt_spark_validate_microbatch_concurrency(strategy, file_format) %}
  {#-- dbt-core runs microbatch batches concurrently unless `concurrent_batches` is false or
       the model references {{ this }}. Hudi's default single-writer mode does not support
       concurrent writers: overlapping commits fail and leave the timeline unreadable for
       later writes. Hudi models must therefore choose explicitly. --#}
  {% set hudi_concurrent_batches_msg -%}
    Microbatch models with file_format 'hudi' must set `concurrent_batches` explicitly.
    Hudi's default single-writer mode does not support concurrent writes, so batches
    running in parallel would fail and leave the table's timeline unusable.
    Set `concurrent_batches=false`, or configure Hudi optimistic concurrency control
    (`hoodie.write.concurrency.mode=optimistic_concurrency_control` with a lock provider)
    and set `concurrent_batches=true`.
  {%- endset %}

  {% if strategy == 'microbatch' and file_format == 'hudi' and config.get('concurrent_batches') is none %}
    {% do exceptions.raise_compiler_error(hudi_concurrent_batches_msg) %}
  {% endif %}
{% endmacro %}
