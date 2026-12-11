{% macro athena__drop_relation(relation) -%}
  {%- set native_drop = config.get('native_drop', default=false) -%}
  {%- set rel_type_object = adapter.get_glue_table_type(relation) -%}
  {%- set rel_type = none if rel_type_object == none else rel_type_object.value -%}
  {%- set natively_droppable = rel_type == 'iceberg_table' or relation.type == 'view' -%}

  {%- if adapter.is_s3_tables_database(relation.database) -%}
    {%- do drop_relation_s3_tables(relation) -%}
  {%- elif native_drop and natively_droppable -%}
    {%- if rel_type == 'iceberg_table' and adapter.is_duckdb_engine() -%}
      {%- do exceptions.warn('native_drop is set, so ' ~ relation ~ ' is dropped with DROP TABLE, which on the Athena DuckDB engine leaves its data in S3 at ' ~ adapter.get_glue_table_location(relation)) -%}
    {%- endif -%}
    {%- do drop_relation_sql(relation) -%}
  {%- else -%}
    {%- do drop_relation_glue(relation) -%}
  {%- endif -%}
{% endmacro %}

{% macro drop_relation_glue(relation) -%}
  {%- do log('Dropping relation via Glue and S3 APIs') -%}
  {%- do adapter.clean_up_table(relation) -%}
  {%- do adapter.delete_from_glue_catalog(relation) -%}
{% endmacro %}

{% macro get_existing_glue_table_type(relation) -%}
  {%- set table_type = adapter.get_glue_table_type(relation) -%}
  {%- if table_type is none -%}
    {% do exceptions.raise_compiler_error(relation ~ ' was not found in the Glue catalog. It may have been dropped while dbt was running.') %}
  {%- endif -%}
  {{ return(table_type.value) }}
{%- endmacro %}

{% macro drop_leftover_relation(relation, target_relation) -%}
  {%- if adapter.shares_data_with(relation, target_relation) -%}
    {%- do log('Leftover ' ~ relation ~ ' shares its data with ' ~ target_relation ~ ', removing it from the Glue catalog only') -%}
    {%- do adapter.delete_from_glue_catalog(relation) -%}
  {%- else -%}
    {%- do drop_relation(relation) -%}
  {%- endif -%}
{% endmacro %}

{% macro drop_relation_s3_tables(relation) -%}
  {# S3 Tables manages its own storage, so we must NOT clean up S3 directly.
     A SQL `DROP TABLE` can't target a federated sub-catalog either (Athena's
     Hive DDL is limited to <schema>.<table> in the query's default catalog),
     so we drop the metadata via Glue, which delegates to S3 Tables and removes
     the underlying data. #}
  {%- do log('Dropping S3 Tables relation via Glue Data Catalog') -%}
  {%- do adapter.delete_from_glue_catalog(relation) -%}
{% endmacro %}

{% macro drop_relation_sql(relation) -%}

  {%- do log('Dropping relation via SQL only') -%}
  {% call statement('drop_relation', auto_begin=False) -%}
    {%- if relation.type == 'view' -%}
      drop {{ relation.type }} if exists {{ relation.render() }}
    {%- else -%}
      drop {{ relation.type }} if exists {{ relation.render() if adapter.is_duckdb_engine() else relation.render_hive() }}
    {% endif %}
  {%- endcall %}
{% endmacro %}

{% macro set_table_classification(relation) -%}
  {#- The DuckDB engine has no `set tblproperties`, and sets the classification itself -#}
  {%- if not adapter.is_duckdb_engine() -%}
    {%- set format = config.get('format', default='parquet') -%}
    {% call statement('set_table_classification', auto_begin=False) -%}
      alter table {{ relation.render_hive() }} set tblproperties ('classification' = '{{ format }}')
    {%- endcall %}
  {%- endif -%}
{%- endmacro %}

{% macro make_temp_relation(base_relation, suffix='__dbt_tmp', temp_schema=none) %}
  {%- set temp_identifier = base_relation.identifier ~ suffix -%}
  {%- set temp_relation = base_relation.incorporate(path={"identifier": temp_identifier}) -%}

  {%- if temp_schema is not none -%}
    {%- set temp_relation = temp_relation.incorporate(path={
      "identifier": temp_identifier,
      "schema": temp_schema
      }) -%}
      {%- do create_schema(temp_relation) -%}
  {% endif %}

  {{ return(temp_relation) }}
{% endmacro %}

{% macro athena__rename_relation(from_relation, to_relation) %}
  {% call statement('rename_relation') -%}
    alter table {{ from_relation.render_hive() }} rename to `{{ to_relation.schema }}`.`{{ to_relation.identifier }}`
  {%- endcall %}
{%- endmacro %}
