with source as (
    {{ frappe_source('postes') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_poste,
    coalesce(json_extract_scalar(donnees, '$.designation_name'), json_extract_scalar(donnees, '$.name')) as poste,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }} as modifie_le,
    _charge_le
from source
