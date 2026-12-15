-- Attention : valeur_texte peut contenir du texte libre saisi par les soignants.
with source as (
    {{ fhir_source('raw_openmrs', 'observations') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_observation,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.encounter') }}                                   as id_rencontre,
    json_extract_scalar(donnees, '$.status')                        as statut,
    {{ fhir_code('$.code') }}                                       as code_concept,
    {{ fhir_libelle('$.code') }}                                    as concept,
    {{ fhir_libelle('$.category[0]') }}                             as categorie,
    {{ fhir_valeur_texte() }}                                       as valeur_texte,
    {{ fhir_valeur_numerique() }}                                   as valeur_numerique,
    json_extract_scalar(donnees, '$.valueQuantity.unit')            as unite,
    {{ horodatage("json_extract_scalar(donnees, '$.effectiveDateTime')") }} as observe_le,
    {{ horodatage("json_extract_scalar(donnees, '$.issued')") }}    as emis_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
