with source as (
    {{ fhir_source('raw_ihris', 'postes') }}
)

select
    json_extract_scalar(donnees, '$.id')                            as id_poste,
    {{ fhir_ref('$.practitioner') }}                                as id_agent,
    {{ fhir_ref('$.location[0]') }}                                 as id_site,
    {{ fhir_ref('$.organization') }}                                as id_organisation,
    {{ fhir_code('$.code[0]') }}                                    as code_poste,
    {{ fhir_libelle('$.code[0]') }}                                 as poste,
    {{ booleen("json_extract_scalar(donnees, '$.active')") }}       as est_actif,
    {{ date_texte("json_extract_scalar(donnees, '$.period.start')") }} as debut,
    {{ date_texte("json_extract_scalar(donnees, '$.period.end')") }}   as fin,
    {{ horodatage("json_extract_scalar(donnees, '$.meta.lastUpdated')") }} as modifie_le,
    _charge_le
from source
