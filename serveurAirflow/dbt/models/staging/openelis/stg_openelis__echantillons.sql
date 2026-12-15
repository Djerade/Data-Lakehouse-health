with source as (
    {{ fhir_source('raw_openelis', 'echantillons') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_echantillon,
    json_extract_scalar(donnees, '$.accessionIdentifier.value')     as numero_echantillon,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.request[0]') }}                                  as id_demande,
    json_extract_scalar(donnees, '$.status')                        as statut,
    {{ fhir_code('$.type') }}                                       as code_type_echantillon,
    {{ fhir_libelle('$.type') }}                                    as type_echantillon,
    {{ horodatage("json_extract_scalar(donnees, '$.collection.collectedDateTime')") }} as preleve_le,
    {{ horodatage("json_extract_scalar(donnees, '$.receivedTime')") }} as recu_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
