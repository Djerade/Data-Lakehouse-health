with source as (
    {{ derniere_version(
        brut('raw_senaite', 'types_echantillon'),
        cle="json_extract_scalar(donnees, '$.uid')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.uid')                           as uid_type_echantillon,
    coalesce(json_extract_scalar(donnees, '$.title'), json_extract_scalar(donnees, '$.Title')) as type_echantillon,
    coalesce(json_extract_scalar(donnees, '$.getPrefix'), json_extract_scalar(donnees, '$.Prefix')) as prefixe,
    json_extract_scalar(donnees, '$.review_state')                  as statut,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}  as modifie_le,
    _charge_le
from source
