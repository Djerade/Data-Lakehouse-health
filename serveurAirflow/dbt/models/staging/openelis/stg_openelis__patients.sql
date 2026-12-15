-- Patients OpenELIS, PSEUDONYMISÉS (même règle que stg_openmrs__patients).
with source as (
    {{ fhir_source('raw_openelis', 'patients') }}
)

select
    {{ pseudonymiser("json_extract_scalar(donnees, '$.id')") }}    as id_patient,
    json_extract_scalar(donnees, '$.gender')                        as sexe,
    year({{ date_texte("json_extract_scalar(donnees, '$.birthDate')") }}) as annee_naissance,
    json_extract_scalar(donnees, '$.address[0].state')              as region_residence,
    json_extract_scalar(donnees, '$.address[0].district')           as district_residence,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
