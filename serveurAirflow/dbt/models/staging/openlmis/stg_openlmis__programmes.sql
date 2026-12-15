with source as (
    {{ dernier_chargement(brut('raw_openlmis', 'programmes')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_programme,
    json_extract_scalar(donnees, '$.code')                  as code,
    json_extract_scalar(donnees, '$.name')                  as nom,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }} as est_actif,
    _charge_le
from source
