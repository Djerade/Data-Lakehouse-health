with source as (
    {{ dernier_chargement(brut('raw_openlmis', 'etablissements')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_etablissement,
    json_extract_scalar(donnees, '$.code')                  as code,
    json_extract_scalar(donnees, '$.name')                  as nom,
    json_extract_scalar(donnees, '$.type.code')             as code_type,
    json_extract_scalar(donnees, '$.type.name')             as type_etablissement,
    json_extract_scalar(donnees, '$.geographicZone.id')     as id_zone,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }}  as est_actif,
    {{ booleen("json_extract_scalar(donnees, '$.enabled')") }} as est_active_dans_lmis,
    {{ date_texte("json_extract_scalar(donnees, '$.goLiveDate')") }} as mise_en_service,
    _charge_le
from source
