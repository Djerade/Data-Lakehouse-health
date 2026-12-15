-- Une ligne par (mouvement, lot d'article).
select
    json_extract_scalar(l.ligne, '$.id')                    as id_ligne,
    m.id_mouvement,
    m.id_magasin,
    m.type_mouvement,
    m.statut,
    m.cree_le,
    m.verifie_le,
    json_extract_scalar(l.ligne, '$.itemId')                as id_article,
    json_extract_scalar(l.ligne, '$.itemCode')              as code_article,
    json_extract_scalar(l.ligne, '$.itemName')              as article,
    json_extract_scalar(l.ligne, '$.batch')                 as lot,
    {{ date_texte("json_extract_scalar(l.ligne, '$.expiryDate')") }} as date_peremption,
    try_cast(json_extract_scalar(l.ligne, '$.packSize') as double)      as taille_conditionnement,
    try_cast(json_extract_scalar(l.ligne, '$.numberOfPacks') as double) as nb_packs,
    try_cast(json_extract_scalar(l.ligne, '$.numberOfPacks') as double)
        * try_cast(json_extract_scalar(l.ligne, '$.packSize') as double) as nb_unites,
    try_cast(json_extract_scalar(l.ligne, '$.totalAfterTax') as double) as montant_ttc
from {{ ref('stg_open_msupply__mouvements') }} as m
cross join unnest(cast(json_parse(m.lignes_json) as array(json))) as l(ligne)
