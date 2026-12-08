{% macro snowflake__validate_on_cluster_by_change(on_cluster_by_change) %}
  {%- set on_cluster_by_change = on_cluster_by_change or 'ignore' -%}
  {% if on_cluster_by_change not in ['ignore', 'warn', 'fail', 'alter'] %}
    {% do exceptions.raise_compiler_error(
      "Invalid value for on_cluster_by_change: '" ~ on_cluster_by_change ~ "'. "
      ~ "Expected one of: ignore, warn, fail, alter."
    ) %}
  {% endif %}
  {{ return(on_cluster_by_change) }}
{% endmacro %}


{% macro snowflake__process_cluster_by_change(on_cluster_by_change, relation, catalog_relation) %}
  {%- set cluster_by = (catalog_relation.cluster_by or '') | trim or none -%}
  {%- set comparison = adapter.compare_cluster_by(relation, cluster_by) -%}
  {% if not comparison['changed'] %}
    {{ return(none) }}
  {% endif %}

  {%- set message -%}
    The cluster_by config on incremental model {{ model.name }} ({{ cluster_by or 'none' }}) does not match the clustering key on {{ relation }} ({{ comparison['live_cluster_by'] or 'none' }}).
  {%- endset -%}

  {% if on_cluster_by_change == 'warn' %}
    {% do exceptions.warn(message) %}

  {% elif on_cluster_by_change == 'fail' %}
    {% set fail_msg %}
      {{ message }}
      They can be reconciled in several ways:
        - set the `on_cluster_by_change` config to alter.
        - Re-run the incremental model with `full_refresh: True` to recreate the table with the configured key.
        - alter the clustering key manually and re-run the process.
    {% endset %}
    {% do exceptions.raise_compiler_error(fail_msg) %}

  {% elif on_cluster_by_change == 'alter' %}
    {{ log('Applying CLUSTER BY change to: ' ~ relation) }}
    {%- set alter_prefix = relation.get_ddl_prefix_for_alter() -%}
    {% call statement('alter_cluster_by') %}
      {% if cluster_by -%}
        alter {{ alter_prefix }} table {{ relation }} cluster by ({{ cluster_by }});
        {% if catalog_relation.automatic_clustering -%}
          alter {{ alter_prefix }} table {{ relation }} resume recluster;
        {%- endif %}
      {%- else -%}
        alter {{ alter_prefix }} table {{ relation }} drop clustering key;
      {%- endif %}
    {% endcall %}
  {% endif %}
{% endmacro %}
