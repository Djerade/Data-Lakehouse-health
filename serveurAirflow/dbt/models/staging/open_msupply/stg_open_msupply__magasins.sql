with source as (
    {{ dernier_chargement(brut('raw_open_msupply', 'magasins')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_magasin,
    json_extract_scalar(donnees, '$.code')                  as code,
    json_extract_scalar(donnees, '$.storeName')             as nom,
    json_extract_scalar(donnees, '$.siteId')                as id_site_omsupply,
    not coalesce({{ booleen("json_extract_scalar(donnees, '$.isDisabled')") }}, false) as est_actif,
    {{ horodatage("json_extract_scalar(donnees, '$.createdDate')") }} as cree_le,
    _charge_le
from source
