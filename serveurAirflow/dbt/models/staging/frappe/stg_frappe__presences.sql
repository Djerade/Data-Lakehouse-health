with source as (
    {{ frappe_source('presences') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_presence,
    json_extract_scalar(donnees, '$.employee')              as id_employe,
    {{ date_texte("json_extract_scalar(donnees, '$.attendance_date')") }} as date_presence,
    json_extract_scalar(donnees, '$.status')                as statut,
    json_extract_scalar(donnees, '$.leave_type')            as type_conge,
    json_extract_scalar(donnees, '$.department')            as departement,
    try_cast(json_extract_scalar(donnees, '$.docstatus') as integer) as etat_document,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }} as modifie_le,
    _charge_le
from source
