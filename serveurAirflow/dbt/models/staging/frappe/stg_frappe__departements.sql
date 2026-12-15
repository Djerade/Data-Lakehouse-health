with source as (
    {{ frappe_source('departements') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_departement,
    json_extract_scalar(donnees, '$.department_name')       as nom,
    json_extract_scalar(donnees, '$.parent_department')     as id_departement_parent,
    json_extract_scalar(donnees, '$.company')               as societe,
    {{ booleen("json_extract_scalar(donnees, '$.is_group')") }} as est_groupe,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }} as modifie_le,
    _charge_le
from source
