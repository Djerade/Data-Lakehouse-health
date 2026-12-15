with source as (
    {{ derniere_version(
        brut('raw_earth_engine', 'ndvi'),
        cle="json_extract_scalar(donnees, '$.image')"
    ) }}
)

select
    json_extract_scalar(donnees, '$.image')                 as id_image,
    {{ date_texte("json_extract_scalar(donnees, '$.date')") }} as date_image,
    -- NDVI réel = valeur brute x facteur (0,0001) : entre -1 et 1
    try_cast(json_extract_scalar(donnees, '$.valeur') as double)
        * coalesce(try_cast(json_extract_scalar(donnees, '$.facteur') as double), 0.0001) as ndvi,
    json_format(json_extract(donnees, '$.zone'))           as zone,
    _charge_le
from source
