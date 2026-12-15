-- Valeurs agrégées DHIS2, extraites en incrémental (lastUpdated) : chaque run n'apporte que les
-- valeurs nouvelles ou modifiées. On garde la dernière version de chaque valeur sur tout l'historique
-- brut, puis on retire celles dont la dernière version est une suppression.
-- storedBy et comment sont volontairement exclus (nom d'utilisateur, texte libre).
with source as (
    {{ derniere_version(
        brut('raw_dhis2', 'valeurs_agregees'),
        cle="json_extract_scalar(donnees, '$.dataElement'),
             json_extract_scalar(donnees, '$.period'),
             json_extract_scalar(donnees, '$.orgUnit'),
             json_extract_scalar(donnees, '$.categoryOptionCombo'),
             json_extract_scalar(donnees, '$.attributeOptionCombo')",
        ordre="json_extract_scalar(donnees, '$.lastUpdated') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.dataElement')           as uid_element,
    json_extract_scalar(donnees, '$.period')                as periode,
    json_extract_scalar(donnees, '$.orgUnit')               as uid_unite,
    json_extract_scalar(donnees, '$.categoryOptionCombo')   as uid_combinaison,
    json_extract_scalar(donnees, '$.attributeOptionCombo')  as uid_combinaison_attribut,
    json_extract_scalar(donnees, '$.value')                 as valeur_texte,
    try_cast(json_extract_scalar(donnees, '$.value') as double) as valeur,
    try_cast(json_extract_scalar(donnees, '$.followup') as boolean) as a_suivre,
    {{ horodatage("json_extract_scalar(donnees, '$.lastUpdated')") }} as modifie_le,
    _charge_le
from source
where not coalesce(try_cast(json_extract_scalar(donnees, '$.deleted') as boolean), false)
