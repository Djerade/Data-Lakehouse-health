{# Table brute Frappe dédoublonnée : dernière version de chaque document (clé « name », date « modified ») #}
{% macro frappe_source(nom_table) -%}
    {{ derniere_version(
        brut('raw_frappe', nom_table),
        cle="json_extract_scalar(donnees, '$.name')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
{%- endmacro %}
