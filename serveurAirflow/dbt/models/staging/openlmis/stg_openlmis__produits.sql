-- Produits commandables (orderables). Un orderable est versionné : on garde la dernière version.
with source as (
    {{ dernier_chargement(brut('raw_openlmis', 'produits')) }}
),

versions as (
    select
        *,
        row_number() over (
            partition by json_extract_scalar(donnees, '$.id')
            order by try_cast(json_extract_scalar(donnees, '$.meta.versionNumber') as bigint) desc nulls last
        ) as rang_version
    from source
)

select
    json_extract_scalar(donnees, '$.id')                    as id_produit,
    json_extract_scalar(donnees, '$.productCode')           as code_produit,
    json_extract_scalar(donnees, '$.fullProductName')       as nom,
    json_extract_scalar(donnees, '$.dispensable.dispensingUnit') as unite_dispensation,
    {{ nombre("json_extract_scalar(donnees, '$.netContent')") }} as contenu_net,
    _charge_le
from versions
where rang_version = 1
