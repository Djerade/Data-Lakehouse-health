with source as (
    {{ fhir_source('raw_openelis', 'demandes') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_demande,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.specimen[0]') }}                                 as id_echantillon,
    {{ fhir_ref('$.requester') }}                                   as id_demandeur,
    json_extract_scalar(donnees, '$.status')                        as statut,
    json_extract_scalar(donnees, '$.priority')                      as priorite,
    {{ fhir_code('$.code') }}                                       as code_analyse,
    {{ fhir_libelle('$.code') }}                                    as analyse,
    {{ horodatage("json_extract_scalar(donnees, '$.authoredOn')") }} as demande_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
