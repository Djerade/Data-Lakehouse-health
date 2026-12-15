with source as (
    {{ fhir_source('raw_openmrs', 'sites') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_site,
    json_extract_scalar(donnees, '$.name')                          as nom,
    json_extract_scalar(donnees, '$.status')                        as statut,
    {{ fhir_ref('$.partOf') }}                                      as id_site_parent,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
