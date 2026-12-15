with source as (
    {{ derniere_version(
        brut('raw_earth_engine', 'temperature_surface'),
        cle="json_extract_scalar(donnees, '$.image')"
    ) }}
)

select
    json_extract_scalar(donnees, '$.image')                 as id_image,
    {{ date_texte("json_extract_scalar(donnees, '$.date')") }} as date_image,
    -- Température réelle = valeur brute x facteur (0,02) en kelvins, convertie en °C
    try_cast(json_extract_scalar(donnees, '$.valeur') as double)
        * coalesce(try_cast(json_extract_scalar(donnees, '$.facteur') as double), 0.02) - 273.15 as temperature_c,
    json_format(json_extract(donnees, '$.zone'))           as zone,
    _charge_le
from source
