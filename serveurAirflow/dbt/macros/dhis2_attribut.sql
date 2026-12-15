{# Valeur du premier attribut DHIS2 trouvé parmi une liste d'UID, dans le JSON d'une personne suivie.
   Liste vide (variable non renseignée) : null, pour ne jamais exposer un attribut non choisi.

   Usage : {{ dhis2_attribut(var('dhis2_attributs_sexe')) }} #}
{% macro dhis2_attribut(uids, colonne='donnees') -%}
    {%- if uids | length == 0 -%}
        cast(null as varchar)
    {%- else -%}
        json_extract_scalar(
            element_at(
                filter(
                    cast(json_extract({{ colonne }}, '$.attributes') as array(json)),
                    a -> json_extract_scalar(a, '$.attribute') in ('{{ uids | join("', '") }}')
                ),
                1
            ),
            '$.value'
        )
    {%- endif -%}
{%- endmacro %}
