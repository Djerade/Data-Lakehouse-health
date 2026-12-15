with source as (
    {{ dernier_chargement(brut('raw_openlmis', 'periodes')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_periode,
    json_extract_scalar(donnees, '$.name')                  as nom,
    json_extract_scalar(donnees, '$.processingSchedule.code') as calendrier,
    {{ date_texte("json_extract_scalar(donnees, '$.startDate')") }} as debut,
    {{ date_texte("json_extract_scalar(donnees, '$.endDate')") }}   as fin,
    _charge_le
from source
