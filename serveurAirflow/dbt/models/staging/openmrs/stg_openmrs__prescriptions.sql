with source as (
    {{ fhir_source('raw_openmrs', 'prescriptions') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_prescription,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.encounter') }}                                   as id_rencontre,
    json_extract_scalar(donnees, '$.status')                        as statut,
    json_extract_scalar(donnees, '$.intent')                        as intention,
    coalesce({{ fhir_ref('$.medicationReference') }}, {{ fhir_code('$.medicationCodeableConcept') }}) as id_medicament,
    coalesce(
        json_extract_scalar(donnees, '$.medicationReference.display'),
        {{ fhir_libelle('$.medicationCodeableConcept') }}
    )                                                               as medicament,
    json_extract_scalar(donnees, '$.dosageInstruction[0].text')     as posologie,
    {{ horodatage("json_extract_scalar(donnees, '$.authoredOn')") }} as prescrit_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
