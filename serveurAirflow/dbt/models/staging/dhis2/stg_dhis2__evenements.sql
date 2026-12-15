-- Événements tracker, extraits en incrémental (updatedAfter) : dernière version de chaque événement
-- sur tout l'historique brut, puis retrait de ceux dont la dernière version est une suppression.
-- La personne suivie est pseudonymisée (même id_personne que stg_dhis2__personnes_suivies) :
-- en TABLE, pour que le sel n'apparaisse pas dans une définition de vue.
{{ config(materialized='table', tags=['nominatif']) }}

with source as (
    {{ derniere_version(
        brut('raw_dhis2', 'evenements'),
        cle="json_extract_scalar(donnees, '$.event')",
        ordre="json_extract_scalar(donnees, '$.updatedAt') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.event')          as uid_evenement,
    json_extract_scalar(donnees, '$.program')        as uid_programme,
    json_extract_scalar(donnees, '$.programStage')   as uid_etape,
    json_extract_scalar(donnees, '$.orgUnit')        as uid_unite,
    {{ pseudonymiser("json_extract_scalar(donnees, '$.trackedEntity')") }} as id_personne,
    json_extract_scalar(donnees, '$.status')         as statut,
    {{ horodatage("json_extract_scalar(donnees, '$.occurredAt')") }} as survenu_le,
    {{ horodatage("json_extract_scalar(donnees, '$.updatedAt')") }}  as modifie_le,
    -- Texte JSON (et non type json, refusé par Iceberg) : relu avec json_parse dans stg_dhis2__evenements_valeurs
    json_format(json_extract(donnees, '$.dataValues')) as valeurs_json,
    _charge_le
from source
where not coalesce(try_cast(json_extract_scalar(donnees, '$.deleted') as boolean), false)