-- Combinaisons d'options de catégories (désagrégations : sexe, tranche d'âge...)
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')                as uid_combinaison,
    json_extract_scalar(donnees, '$.name')              as nom,
    json_extract_scalar(donnees, '$.code')              as code,
    json_extract_scalar(donnees, '$.categoryCombo.id')  as uid_combinaison_categories,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'categoryOptionCombos'
