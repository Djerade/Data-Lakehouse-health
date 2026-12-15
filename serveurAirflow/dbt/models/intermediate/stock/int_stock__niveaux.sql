-- Stock par lot (photographie du dernier run), raccordé à l'établissement DHIS2 et au produit commun.
-- Une seule source aujourd'hui (Open mSupply) : ajouter ici les autres systèmes de stock par union.
select
    'open_msupply'                                  as systeme,
    s.id_ligne_stock,
    s.id_magasin                                    as id_site_systeme,
    c.uid_dhis2,
    s.id_article                                    as id_produit_systeme,
    p.code_produit,
    s.article                                       as produit,
    s.lot,
    s.date_peremption,
    s.unites_disponibles,
    s.unites_total,
    s.prix_achat_pack / nullif(s.taille_conditionnement, 0) as prix_achat_unitaire,
    s.est_bloque,
    s._charge_le                                    as photographie_le
from {{ ref('stg_open_msupply__stock') }} as s
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = 'open_msupply' and c.id_systeme = s.id_magasin
left join {{ ref('int_referentiel__produits') }} as p
       on p.systeme = 'open_msupply' and p.id_systeme = s.id_article
