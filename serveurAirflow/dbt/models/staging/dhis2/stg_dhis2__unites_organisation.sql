with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')                                    as uid_unite,
    json_extract_scalar(donnees, '$.name')                                  as nom,
    json_extract_scalar(donnees, '$.code')                                  as code,
    try_cast(json_extract_scalar(donnees, '$.level') as integer)            as niveau,
    json_extract_scalar(donnees, '$.path')                                  as chemin,
    json_extract_scalar(donnees, '$.parent.id')                             as uid_parent,
    try_cast(substr(json_extract_scalar(donnees, '$.openingDate'), 1, 10) as date) as date_ouverture,
    try_cast(substr(json_extract_scalar(donnees, '$.closedDate'), 1, 10) as date)  as date_fermeture,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }}              as modifie_le,
    _charge_le
from source
where _sous_type = 'organisationUnits'