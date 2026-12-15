with source as (
    {{ fhir_source('raw_openelis', 'resultats') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_resultat,
    {{ pseudonymiser(fhir_ref('$.subject')) }}                      as id_patient,
    {{ fhir_ref('$.basedOn[0]') }}                                  as id_demande,
    {{ fhir_ref('$.specimen') }}                                    as id_echantillon,
    {{ fhir_ref('$.performer[0]') }}                                as id_laboratoire,
    json_extract_scalar(donnees, '$.status')                        as statut,
    {{ fhir_code('$.code') }}                                       as code_analyse,
    {{ fhir_libelle('$.code') }}                                    as analyse,
    {{ fhir_valeur_texte() }}                                       as valeur_texte,
    {{ fhir_valeur_numerique() }}                                   as valeur_numerique,
    json_extract_scalar(donnees, '$.valueQuantity.unit')            as unite,
    {{ fhir_code('$.interpretation[0]') }}                          as interpretation,
    {{ horodatage("json_extract_scalar(donnees, '$.effectiveDateTime')") }} as effectue_le,
    {{ horodatage("json_extract_scalar(donnees, '$.issued')") }}    as emis_le,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
