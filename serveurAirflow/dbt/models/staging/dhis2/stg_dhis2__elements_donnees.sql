with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')                as uid_element,
    json_extract_scalar(donnees, '$.name')              as nom,
    json_extract_scalar(donnees, '$.code')              as code,
    json_extract_scalar(donnees, '$.valueType')         as type_valeur,
    json_extract_scalar(donnees, '$.aggregationType')   as type_agregation,
    json_extract_scalar(donnees, '$.domainType')        as domaine,
    json_extract_scalar(donnees, '$.categoryCombo.id')  as uid_combinaison_categories,
    json_extract_scalar(donnees, '$.optionSet.id')      as uid_ensemble_options,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'dataElements'