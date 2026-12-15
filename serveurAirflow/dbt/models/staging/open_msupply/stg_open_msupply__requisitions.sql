with source as (
    {{ derniere_version(
        brut('raw_open_msupply', 'requisitions'),
        cle="json_extract_scalar(donnees, '$.id')"
    ) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_requisition,
    _sous_type                                              as id_magasin,
    json_extract_scalar(donnees, '$.requisitionNumber')     as numero,
    json_extract_scalar(donnees, '$.type')                  as type_requisition,
    json_extract_scalar(donnees, '$.status')                as statut,
    json_extract_scalar(donnees, '$.otherPartyId')          as id_partenaire,
    json_extract_scalar(donnees, '$.otherPartyName')        as partenaire,
    json_extract_scalar(donnees, '$.programName')           as programme,
    {{ booleen("json_extract_scalar(donnees, '$.isEmergency')") }} as est_urgente,
    {{ horodatage("json_extract_scalar(donnees, '$.createdDatetime')") }}   as creee_le,
    {{ horodatage("json_extract_scalar(donnees, '$.sentDatetime')") }}      as envoyee_le,
    {{ horodatage("json_extract_scalar(donnees, '$.finalisedDatetime')") }} as finalisee_le,
    -- Texte JSON (et non type json, refusé par Iceberg) : relu avec json_parse dans stg_open_msupply__requisitions_lignes
    json_format(json_extract(donnees, '$.lines.nodes'))     as lignes_json,
    _charge_le
from source
