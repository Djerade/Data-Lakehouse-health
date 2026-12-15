-- En-têtes de réquisitions (commandes périodiques des établissements). Extraction incrémentale.
with source as (
    {{ derniere_version(
        brut('raw_openlmis', 'requisitions'),
        cle="json_extract_scalar(donnees, '$.id')",
        ordre="json_extract_scalar(donnees, '$.modifiedDate') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.id')                        as id_requisition,
    json_extract_scalar(donnees, '$.facility.id')               as id_etablissement,
    json_extract_scalar(donnees, '$.program.id')                as id_programme,
    json_extract_scalar(donnees, '$.processingPeriod.id')       as id_periode,
    json_extract_scalar(donnees, '$.status')                    as statut,
    {{ booleen("json_extract_scalar(donnees, '$.emergency')") }} as est_urgente,
    {{ date_texte("json_extract_scalar(donnees, '$.processingPeriod.startDate')") }} as debut_periode,
    {{ date_texte("json_extract_scalar(donnees, '$.processingPeriod.endDate')") }}   as fin_periode,
    {{ horodatage("json_extract_scalar(donnees, '$.createdDate')") }}  as creee_le,
    {{ horodatage("json_extract_scalar(donnees, '$.modifiedDate')") }} as modifie_le,
    _charge_le
from source
