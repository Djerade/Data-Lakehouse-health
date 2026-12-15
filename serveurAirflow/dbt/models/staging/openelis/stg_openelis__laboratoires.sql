with source as (
    {{ fhir_source('raw_openelis', 'laboratoires') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_laboratoire,
    json_extract_scalar(donnees, '$.name')                          as nom,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }}       as est_actif,
    {{ fhir_libelle('$.type[0]') }}                                 as type_organisation,
    {{ fhir_ref('$.partOf') }}                                      as id_organisation_parente,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
