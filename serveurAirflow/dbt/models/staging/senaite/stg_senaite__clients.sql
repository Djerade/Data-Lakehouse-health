-- Clients du laboratoire (établissements qui envoient des échantillons). Pas de coordonnées.
with source as (
    {{ derniere_version(
        brut('raw_senaite', 'clients'),
        cle="json_extract_scalar(donnees, '$.uid')",
        ordre="json_extract_scalar(donnees, '$.modified') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.uid')                           as uid_client,
    coalesce(json_extract_scalar(donnees, '$.title'), json_extract_scalar(donnees, '$.Name')) as nom,
    coalesce(json_extract_scalar(donnees, '$.getClientID'), json_extract_scalar(donnees, '$.ClientID')) as code_client,
    json_extract_scalar(donnees, '$.review_state')                  as statut,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}  as modifie_le,
    _charge_le
from source
