-- Jeux de données (formulaires de saisie agrégée)
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')          as uid_jeu_donnees,
    json_extract_scalar(donnees, '$.name')        as nom,
    json_extract_scalar(donnees, '$.code')        as code,
    json_extract_scalar(donnees, '$.periodType')  as type_periode,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'dataSets'
