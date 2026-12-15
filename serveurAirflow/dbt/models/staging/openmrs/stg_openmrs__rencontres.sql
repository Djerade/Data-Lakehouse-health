with source as (
    {{ fhir_source('raw_openmrs', 'rencontres') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_rencontre,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    regexp_extract(json_extract_scalar(donnees, '$.location[0].location.reference'), '([^/]+)$', 1) as id_site,
    json_extract_scalar(donnees, '$.status')                        as statut,
    json_extract_scalar(donnees, '$.class.code')                    as classe,
    {{ fhir_code('$.type[0]') }}                                    as code_type,
    {{ fhir_libelle('$.type[0]') }}                                 as type_rencontre,
    {{ fhir_ref('$.partOf') }}                                      as id_visite,
    {{ horodatage("json_extract_scalar(donnees, '$.period.start')") }} as debut_le,
    {{ horodatage("json_extract_scalar(donnees, '$.period.end')") }}   as fin_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
