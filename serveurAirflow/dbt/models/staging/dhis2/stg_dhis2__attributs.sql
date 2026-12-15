-- Attributs des personnes suivies (métadonnées seulement, aucune valeur) : sert à choisir les UID
-- des variables dbt dhis2_attributs_sexe et dhis2_attributs_date_naissance.
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')            as uid_attribut,
    json_extract_scalar(donnees, '$.name')          as nom,
    json_extract_scalar(donnees, '$.code')          as code,
    json_extract_scalar(donnees, '$.valueType')     as type_valeur,
    json_extract_scalar(donnees, '$.optionSet.id')  as uid_ensemble_options,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'trackedEntityAttributes'
