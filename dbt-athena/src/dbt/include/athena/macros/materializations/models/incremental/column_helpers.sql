{% macro alter_relation_add_columns(relation, add_columns = none, table_type = 'hive') -%}
  {% if add_columns is none %}
    {% set add_columns = [] %}
  {% endif %}

  {% if adapter.is_duckdb_engine() %}
    {%- for column in add_columns -%}
      {% set sql -%}
        alter table {{ relation }} add column {{ adapter.quote(column.name) }} {{ adapter.duckdb_data_type(column.data_type) }}
      {%- endset -%}
      {% do run_query(sql) %}
    {%- endfor -%}
    {{ return(none) }}
  {% endif %}

  {% set sql -%}
      alter {{ relation.type }} {{ relation.render_hive() }}
          add columns (
            {%- for column in add_columns -%}
                {{ column.quoted_hive }} {{ ddl_data_type(column.data_type, table_type) }}{{ ', ' if not loop.last }}
            {%- endfor -%}
          )
  {%- endset -%}

  {% if (add_columns | length) > 0 %}
    {{ return(run_query(sql)) }}
  {% endif %}
{% endmacro %}

{% macro alter_relation_drop_columns(relation, remove_columns = none) -%}
  {% if remove_columns is none %}
    {% set remove_columns = [] %}
  {% endif %}

  {%- for column in remove_columns -%}
    {% set sql -%}
      {%- if adapter.is_duckdb_engine() -%}
      alter table {{ relation }} drop column {{ adapter.quote(column.name) }}
      {%- else -%}
      alter {{ relation.type }} {{ relation.render_hive() }} drop column {{ column.quoted_hive }}
      {%- endif -%}
    {% endset %}
    {% do run_query(sql) %}
  {%- endfor -%}
{% endmacro %}


{% macro alter_relation_replace_columns(relation, replace_columns = none, table_type = 'hive') -%}
  {% if replace_columns is none %}
    {% set replace_columns = [] %}
  {% endif %}

  {% if adapter.is_duckdb_engine() and (replace_columns | length) > 0 %}
    {% set sql -%}
      call glue_replace_columns('{{ (adapter.quote(relation.schema) ~ "." ~ adapter.quote(relation.identifier)) | replace("'", "''") }}', {
        {%- for column in replace_columns -%}
          '{{ column.name | replace("'", "''") }}': '{{ adapter.duckdb_data_type(column.data_type) | replace("'", "''") }}'{{ ', ' if not loop.last }}
        {%- endfor -%}
      }, keep_comments := true)
    {%- endset -%}
    {{ return(run_query(sql)) }}
  {% endif %}

  {% set sql -%}
      alter {{ relation.type }} {{ relation.render_hive() }}
          replace columns (
            {%- for column in replace_columns -%}
                {{ column.quoted_hive }} {{ ddl_data_type(column.data_type, table_type) }}{{ ', ' if not loop.last }}
            {%- endfor -%}
          )
  {%- endset -%}

  {% if (replace_columns | length) > 0 %}
    {{ return(run_query(sql)) }}
  {% endif %}
{% endmacro %}

{% macro alter_relation_rename_column(relation, source_column, target_column, target_column_type, table_type = 'hive') -%}
  {% if adapter.is_duckdb_engine() %}
    {% set sql -%}
      alter table {{ relation }} rename column {{ adapter.quote(source_column) }} to {{ adapter.quote(target_column) }}
    {%- endset -%}
    {{ return(run_query(sql)) }}
  {% endif %}

  {% set sql -%}
      alter {{ relation.type }} {{ relation.render_pure() }}
          change column `{{ source_column | replace('`', '``') }}` `{{ target_column | replace('`', '``') }}` {{ ddl_data_type(target_column_type, table_type) }}
  {%- endset -%}
  {{ return(run_query(sql)) }}
{% endmacro %}
