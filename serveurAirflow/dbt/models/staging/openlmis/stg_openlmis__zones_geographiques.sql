with source as (
    {{ dernier_chargement(brut('raw_openlmis', 'zones_geographiques')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_zone,
    json_extract_scalar(donnees, '$.code')                  as code,
    json_extract_scalar(donnees, '$.name')                  as nom,
    try_cast(json_extract_scalar(donnees, '$.level.levelNumber') as integer) as niveau,
    json_extract_scalar(donnees, '$.level.name')            as nom_niveau,
    json_extract_scalar(donnees, '$.parent.id')             as id_zone_parente,
    try_cast(json_extract_scalar(donnees, '$.catchmentPopulation') as bigint) as population_desservie,
    _charge_le
from source
