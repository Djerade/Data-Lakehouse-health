with source as (
    {{ fhir_source('raw_openmrs', 'conditions') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_condition,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.encounter') }}                                   as id_rencontre,
    {{ fhir_code('$.clinicalStatus') }}                             as statut_clinique,
    {{ fhir_code('$.verificationStatus') }}                         as statut_verification,
    {{ fhir_code('$.code') }}                                       as code_diagnostic,
    {{ fhir_libelle('$.code') }}                                    as diagnostic,
    {{ horodatage("json_extract_scalar(donnees, '$.onsetDateTime')") }} as debut_le,
    {{ horodatage("json_extract_scalar(donnees, '$.recordedDate')") }}  as enregistre_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
