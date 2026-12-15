-- Personnes suivies DHIS2, PSEUDONYMISÉES : ni nom, ni téléphone, ni identifiant DHIS2 en clair.
-- On garde seulement le sexe et l'année de naissance, lus dans les attributs choisis
-- (variables dbt dhis2_attributs_sexe et dhis2_attributs_date_naissance).
-- En TABLE et non en vue : le sel de pseudonymisation n'apparaît pas dans SHOW CREATE VIEW.
{{ config(materialized='table', tags=['nominatif']) }}

with source as (
    {{ derniere_version(
        brut('raw_dhis2', 'entites_suivies'),
        cle="json_extract_scalar(donnees, '$.trackedEntity')",
        ordre="json_extract_scalar(donnees, '$.updatedAt') desc, _charge_le desc"
    ) }}
)

select
    {{ pseudonymiser("json_extract_scalar(donnees, '$.trackedEntity')") }} as id_personne,
    json_extract_scalar(donnees, '$.trackedEntityType')     as uid_type_entite,
    json_extract_scalar(donnees, '$.orgUnit')               as uid_unite,
    {{ dhis2_attribut(var('dhis2_attributs_sexe')) }}       as sexe,
    year(try_cast(substr({{ dhis2_attribut(var('dhis2_attributs_date_naissance')) }}, 1, 10) as date)) as annee_naissance,
    {{ horodatage("json_extract_scalar(donnees, '$.createdAt')") }} as cree_le,
    {{ horodatage("json_extract_scalar(donnees, '$.updatedAt')") }} as modifie_le,
    _charge_le
from source
where not coalesce(try_cast(json_extract_scalar(donnees, '$.deleted') as boolean), false)
