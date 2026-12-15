-- Programmes tracker DHIS2 : WITH_REGISTRATION (personnes suivies) ou WITHOUT_REGISTRATION
-- (événements simples, sans personne).
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')           as uid_programme,
    json_extract_scalar(donnees, '$.name')         as nom,
    json_extract_scalar(donnees, '$.code')         as code,
    json_extract_scalar(donnees, '$.programType')  as type_programme,
    json_extract_scalar(donnees, '$.programType') = 'WITH_REGISTRATION' as avec_inscription,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'programs'
