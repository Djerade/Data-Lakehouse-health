-- Indicateurs DHIS2 (définitions seulement) : formule numérateur / dénominateur sur des UID
-- d'éléments de données, ex. « #{fbfJHSPpUQD.pq2XI5kz2BY} ». Les valeurs ne sont pas extraites
-- (pas d'analytics) : on peut les recalculer à partir de stg_dhis2__valeurs_agregees.
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
)

select
    json_extract_scalar(donnees, '$.id')                as uid_indicateur,
    json_extract_scalar(donnees, '$.name')              as nom,
    json_extract_scalar(donnees, '$.code')              as code,
    json_extract_scalar(donnees, '$.numerator')         as numerateur,
    json_extract_scalar(donnees, '$.denominator')       as denominateur,
    json_extract_scalar(donnees, '$.indicatorType.id')  as uid_type_indicateur,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where _sous_type = 'indicators'
