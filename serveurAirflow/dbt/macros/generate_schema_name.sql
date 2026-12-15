{# Schéma = la valeur de +schema telle quelle (staging, marts_labo...), sans le préfixe du profil.
   Sans +schema : le schéma du profil (analytics).
   Sans cette macro, dbt créerait analytics_staging, analytics_marts_labo... #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}
