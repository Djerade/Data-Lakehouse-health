with source as (
    {{ derniere_version(
        brut('raw_senaite', 'services_analyse'),
        cle="json_extract_scalar(donnees, '$.uid')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.uid')                           as uid_service,
    coalesce(json_extract_scalar(donnees, '$.getKeyword'), json_extract_scalar(donnees, '$.Keyword')) as code_analyse,
    coalesce(json_extract_scalar(donnees, '$.title'), json_extract_scalar(donnees, '$.Title')) as analyse,
    coalesce(json_extract_scalar(donnees, '$.getCategoryTitle'), json_extract_scalar(donnees, '$.Category.title')) as categorie,
    coalesce(json_extract_scalar(donnees, '$.getUnit'), json_extract_scalar(donnees, '$.Unit')) as unite,
    {{ nombre("coalesce(json_extract_scalar(donnees, '$.getMaxTimeAllowed.days'), json_extract_scalar(donnees, '$.MaxTimeAllowed.days'))") }} as delai_max_jours,
    json_extract_scalar(donnees, '$.review_state')                  as statut,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}  as modifie_le,
    _charge_le
from source
