-- Articles : extraits magasin par magasin, donc en plusieurs copies. On n'en garde qu'une par id.
with source as (
    {{ dernier_chargement(brut('raw_open_msupply', 'articles')) }}
),

uniques as (
    select
        *,
        row_number() over (partition by json_extract_scalar(donnees, '$.id') order by _sous_type) as rang
    from source
)

select
    json_extract_scalar(donnees, '$.id')                    as id_article,
    json_extract_scalar(donnees, '$.code')                  as code,
    json_extract_scalar(donnees, '$.name')                  as nom,
    json_extract_scalar(donnees, '$.unitName')              as unite,
    json_extract_scalar(donnees, '$.strength')              as dosage,
    {{ nombre("json_extract_scalar(donnees, '$.defaultPackSize')") }} as taille_conditionnement,
    {{ booleen("json_extract_scalar(donnees, '$.isVaccine')") }}       as est_vaccin,
    json_extract_scalar(donnees, '$.atcCategory')           as categorie_atc,
    json_extract_scalar(donnees, '$.msupplyUniversalCode')  as code_universel,
    _charge_le
from uniques
where rang = 1
