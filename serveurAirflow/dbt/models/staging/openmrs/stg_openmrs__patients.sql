-- Patients OpenMRS, PSEUDONYMISÉS : ni nom, ni identifiant national, ni téléphone, ni adresse précise.
-- On garde le sexe, l'année de naissance et la région/le district de résidence.
with source as (
    {{ fhir_source('raw_openmrs', 'patients') }}
)

select
    {{ pseudonymiser("json_extract_scalar(donnees, '$.id')") }}    as id_patient,
    json_extract_scalar(donnees, '$.gender')                        as sexe,
    year({{ date_texte("json_extract_scalar(donnees, '$.birthDate')") }}) as annee_naissance,
    json_extract_scalar(donnees, '$.address[0].state')              as region_residence,
    json_extract_scalar(donnees, '$.address[0].district')           as district_residence,
    coalesce(
        {{ booleen("json_extract_scalar(donnees, '$.deceasedBoolean')") }},
        json_extract_scalar(donnees, '$.deceasedDateTime') is not null
    )                                                               as est_decede,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }}       as est_actif,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
