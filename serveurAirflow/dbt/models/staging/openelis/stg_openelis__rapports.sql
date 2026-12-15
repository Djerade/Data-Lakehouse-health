with source as (
    {{ fhir_source('raw_openelis', 'rapports') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_rapport,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.basedOn[0]') }}                                  as id_demande,
    json_extract_scalar(donnees, '$.status')                        as statut,
    {{ fhir_code('$.code') }}                                       as code_rapport,
    {{ fhir_libelle('$.code') }}                                    as rapport,
    json_array_length(json_extract(donnees, '$.result'))            as nb_resultats,
    {{ horodatage("json_extract_scalar(donnees, '$.effectiveDateTime')") }} as effectue_le,
    {{ horodatage("json_extract_scalar(donnees, '$.issued')") }}    as emis_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
