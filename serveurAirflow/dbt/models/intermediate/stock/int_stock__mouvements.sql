-- Lignes de mouvements de stock avec leur sens : +1 entrée, -1 sortie, 0 sans effet (reconditionnement).
-- quantite_signee = nb_unites x sens : la somme donne la variation de stock.
select
    'open_msupply'                                  as systeme,
    l.id_ligne,
    l.id_mouvement,
    l.id_magasin                                    as id_site_systeme,
    c.uid_dhis2,
    l.id_article                                    as id_produit_systeme,
    p.code_produit,
    l.article                                       as produit,
    l.lot,
    l.type_mouvement,
    l.statut,
    case
        when l.type_mouvement in ('INBOUND_SHIPMENT', 'INVENTORY_ADDITION', 'CUSTOMER_RETURN') then 1
        when l.type_mouvement in ('OUTBOUND_SHIPMENT', 'PRESCRIPTION', 'INVENTORY_REDUCTION', 'SUPPLIER_RETURN') then -1
        else 0
    end                                             as sens,
    l.nb_unites,
    l.nb_unites * case
        when l.type_mouvement in ('INBOUND_SHIPMENT', 'INVENTORY_ADDITION', 'CUSTOMER_RETURN') then 1
        when l.type_mouvement in ('OUTBOUND_SHIPMENT', 'PRESCRIPTION', 'INVENTORY_REDUCTION', 'SUPPLIER_RETURN') then -1
        else 0
    end                                             as quantite_signee,
    l.montant_ttc,
    coalesce(l.verifie_le, l.cree_le)               as mouvement_le
from {{ ref('stg_open_msupply__mouvements_lignes') }} as l
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = 'open_msupply' and c.id_systeme = l.id_magasin
left join {{ ref('int_referentiel__produits') }} as p
       on p.systeme = 'open_msupply' and p.id_systeme = l.id_article
