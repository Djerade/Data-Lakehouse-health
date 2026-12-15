-- Lots en stock, photographie du dernier run. Quantités en conditionnements (packs) et en unités.
with source as (
    {{ dernier_chargement(brut('raw_open_msupply', 'stock')) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_ligne_stock,
    coalesce(json_extract_scalar(donnees, '$.storeId'), _sous_type) as id_magasin,
    json_extract_scalar(donnees, '$.itemId')                as id_article,
    json_extract_scalar(donnees, '$.itemName')              as article,
    json_extract_scalar(donnees, '$.batch')                 as lot,
    {{ date_texte("json_extract_scalar(donnees, '$.expiryDate')") }}      as date_peremption,
    {{ date_texte("json_extract_scalar(donnees, '$.manufactureDate')") }} as date_fabrication,
    {{ nombre("json_extract_scalar(donnees, '$.packSize')") }}              as taille_conditionnement,
    {{ nombre("json_extract_scalar(donnees, '$.availableNumberOfPacks')") }} as packs_disponibles,
    {{ nombre("json_extract_scalar(donnees, '$.totalNumberOfPacks')") }}     as packs_total,
    {{ nombre("json_extract_scalar(donnees, '$.availableNumberOfPacks')") }}
        * {{ nombre("json_extract_scalar(donnees, '$.packSize')") }}        as unites_disponibles,
    {{ nombre("json_extract_scalar(donnees, '$.totalNumberOfPacks')") }}
        * {{ nombre("json_extract_scalar(donnees, '$.packSize')") }}        as unites_total,
    {{ nombre("json_extract_scalar(donnees, '$.costPricePerPack')") }}      as prix_achat_pack,
    {{ nombre("json_extract_scalar(donnees, '$.sellPricePerPack')") }}      as prix_vente_pack,
    json_extract_scalar(donnees, '$.locationName')          as emplacement,
    json_extract_scalar(donnees, '$.supplierName')          as fournisseur,
    {{ booleen("json_extract_scalar(donnees, '$.onHold')") }} as est_bloque,
    _charge_le
from source
