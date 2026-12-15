-- Étapes des programmes tracker (programStages) : chaque événement appartient à une étape.
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')          as uid_etape,
    json_extract_scalar(donnees, '$.name')        as nom,
    json_extract_scalar(donnees, '$.program.id')  as uid_programme,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'programStages'
