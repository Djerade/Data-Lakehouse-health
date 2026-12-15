-- Personnel de santé iHRIS, sans nom ni coordonnées (l'identifiant iHRIS est gardé : c'est une
-- donnée RH interne, nécessaire pour suivre les affectations).
with source as (
    {{ fhir_source('raw_ihris', 'personnel') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_agent,
    json_extract_scalar(donnees, '$.gender')                        as sexe,
    year({{ date_texte("json_extract_scalar(donnees, '$.birthDate')") }}) as annee_naissance,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }}       as est_actif,
    {{ fhir_code('$.qualification[0].code') }}                      as code_qualification,
    {{ fhir_libelle('$.qualification[0].code') }}                   as qualification,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
