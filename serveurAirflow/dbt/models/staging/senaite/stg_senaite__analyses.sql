-- Analyses (Analysis) : une ligne par analyse demandée sur un échantillon, avec son résultat.
-- Une analyse est rangée dans son échantillon : parent_uid sert de repli quand getRequestUID est absent.
with source as (
    {{ derniere_version(
        brut('raw_senaite', 'analyses'),
        cle="json_extract_scalar(donnees, '$.uid')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.uid')                           as uid_analyse,
    coalesce(json_extract_scalar(donnees, '$.getRequestUID'), json_extract_scalar(donnees, '$.parent_uid')) as uid_echantillon,
    coalesce(json_extract_scalar(donnees, '$.getServiceUID'), json_extract_scalar(donnees, '$.AnalysisService.uid')) as uid_service,
    coalesce(json_extract_scalar(donnees, '$.getKeyword'), json_extract_scalar(donnees, '$.Keyword')) as code_analyse,
    coalesce(json_extract_scalar(donnees, '$.title'), json_extract_scalar(donnees, '$.Title')) as analyse,
    coalesce(json_extract_scalar(donnees, '$.getResult'), json_extract_scalar(donnees, '$.Result')) as valeur_texte,
    {{ nombre("coalesce(json_extract_scalar(donnees, '$.getResult'), json_extract_scalar(donnees, '$.Result'))") }} as valeur_numerique,
    coalesce(json_extract_scalar(donnees, '$.getUnit'), json_extract_scalar(donnees, '$.Unit')) as unite,
    json_extract_scalar(donnees, '$.review_state')                  as statut,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getResultCaptureDate'), json_extract_scalar(donnees, '$.ResultCaptureDate'))") }} as resultat_le,
    {{ horodatage("coalesce(json_extract_scalar(donnees, '$.getDateVerified'), json_extract_scalar(donnees, '$.DateVerified'))") }}           as verifie_le,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}  as modifie_le,
    _charge_le
from source
