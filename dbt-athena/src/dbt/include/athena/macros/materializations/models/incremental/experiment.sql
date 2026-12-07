{% if use_ha %}
    {% do rename_relation("customers", "customers__bkp") %}
{% endif %}
