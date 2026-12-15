-- Échantillons (AnalysisRequest). Un échantillon est rangé dans le dossier de son client :
-- parent_uid sert de repli quand getClientUID est absent.
with source as (
    {{ derniere_version(
        brut('raw_senaite', 'echantillons'),
        cle="json_extract_scalar(donnees, '$.uid')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.uid')                           as uid_echantillon,
    coalesce(json_extract_scalar(donnees, '$.getId'), json_extract_scalar(donnees, '$.id')) as code_echantillon,
    coalesce(json_extract_scalar(donnees, '$.getClientUID'), json_extract_scalar(donnees, '$.parent_uid')) as uid_client,
    coalesce(json_extract_scalar(donnees, '$.getSampleTypeUID'), json_extract_scalar(donnees, '$.SampleType.uid')) as uid_type_echantillon,
    coalesce(json_extract_scalar(donnees, '$.getSampleTypeTitle'), json_extract_scalar(donnees, '$.SampleType.title')) as type_echantillon,
    json_extract_scalar(donnees, '$.review_state')                  as statut,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getDateSampled'), json_extract_scalar(donnees, '$.DateSampled'))") }}     as preleve_le,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getDateReceived'), json_extract_scalar(donnees, '$.DateReceived'))") }}   as recu_le,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getDateVerified'), json_extract_scalar(donnees, '$.DateVerified'))") }}   as verifie_le,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getDatePublished'), json_extract_scalar(donnees, '$.DatePublished'))") }} as publie_le,
    {{ horodatage("json_extract_scalar(donnees, '$.created')") }}   as cree_le,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}  as modifie_le,
    _charge_le
from source
