-- Demandes de congé. Le motif (texte libre) n'est pas repris.
with source as (
    {{ frappe_source('conges') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_conge,
    json_extract_scalar(donnees, '$.employee')              as id_employe,
    json_extract_scalar(donnees, '$.leave_type')            as type_conge,
    {{ date_texte("json_extract_scalar(donnees, '$.from_date')") }}    as debut,
    {{ date_texte("json_extract_scalar(donnees, '$.to_date')") }}      as fin,
    {{ nombre("json_extract_scalar(donnees, '$.total_leave_days')") }} as nb_jours,
    json_extract_scalar(donnees, '$.status')                as statut,
    try_cast(json_extract_scalar(donnees, '$.docstatus') as integer) as etat_document,
    {{ date_texte("json_extract_scalar(donnees, '$.posting_date')") }} as demande_le,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}     as modifie_le,
    _charge_le
from source
