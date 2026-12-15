{# Extraction complète à chaque run : on ne garde que les lignes du dernier run chargé. #}
{% macro dernier_chargement(relation) %}
    select *
    from {{ relation }}
    where _run_id = (select max_by(_run_id, _charge_le) from {{ relation }})
{% endmacro %}


{# Extraction incrémentale (avec recouvrement) : dernière version de chaque enregistrement.
   cle   : expression SQL de l'identifiant, ex. json_extract_scalar(donnees, '$.event')
   ordre : expression de tri, la plus récente en premier #}
{% macro derniere_version(relation, cle, ordre='_charge_le desc') %}
    select *
    from (
        select
            *,
            row_number() over (partition by {{ cle }} order by {{ ordre }}) as _rang
        from {{ relation }}
    )
    where _rang = 1
{% endmacro %}