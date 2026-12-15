-- Une ligne par (réquisition, article) : quantités demandées, approuvées, fournies, CMM, stock.
select
    json_extract_scalar(l.ligne, '$.id')                    as id_ligne,
    r.id_requisition,
    r.id_magasin,
    r.type_requisition,
    r.statut,
    r.programme,
    r.creee_le,
    json_extract_scalar(l.ligne, '$.itemId')                as id_article,
    json_extract_scalar(l.ligne, '$.itemName')              as article,
    try_cast(json_extract_scalar(l.ligne, '$.requestedQuantity') as double)         as quantite_demandee,
    try_cast(json_extract_scalar(l.ligne, '$.suggestedQuantity') as double)         as quantite_suggeree,
    try_cast(json_extract_scalar(l.ligne, '$.approvedQuantity') as double)          as quantite_approuvee,
    try_cast(json_extract_scalar(l.ligne, '$.supplyQuantity') as double)            as quantite_fournie,
    try_cast(json_extract_scalar(l.ligne, '$.averageMonthlyConsumption') as double) as consommation_mensuelle_moyenne,
    try_cast(json_extract_scalar(l.ligne, '$.availableStockOnHand') as double)      as stock_disponible
from {{ ref('stg_open_msupply__requisitions') }} as r
cross join unnest(cast(json_parse(r.lignes_json) as array(json))) as l(ligne)
