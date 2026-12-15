with source as (
    {{ frappe_source('sites') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_site,
    coalesce(json_extract_scalar(donnees, '$.branch'), json_extract_scalar(donnees, '$.name')) as nom,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }} as modifie_le,
    _charge_le
from source
