{#
    We expect a syntax error if dbt show is invoked both with a --limit flag to show
    and with a limit predicate embedded in its inline query. No special handling is
    provided out-of-box.
#}
{% macro get_show_sql(compiled_code, sql_header, limit) -%}
  {%- if sql_header is not none -%}
  {{ sql_header }}
  {%- endif %}
  {{ get_limit_subquery_sql(compiled_code, limit) }}
{% endmacro %}

{#
    Override <adapter>__get_limit_sql(sql, limit) to limit the full query.
    For example, a dialect using SELECT TOP can insert the limit into the
    outer SELECT while leaving CTEs and nested queries unchanged.
#}
{%- macro get_limit_subquery_sql(sql, limit) -%}
  {{ adapter.dispatch('get_limit_sql', 'dbt')(sql, limit) }}
{%- endmacro -%}

{% macro default__get_limit_sql(sql, limit) %}
  {{ sql }}
  {% if limit is not none %}
  limit {{ limit }}
  {%- endif -%}
{% endmacro %}
