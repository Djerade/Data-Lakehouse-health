{{ config(properties={"partitioning": "ARRAY['month(date_mouvement)']"}) }}

-- Mouvements de stock (hors annulés), une ligne par ligne de mouvement.
-- Consommation = somme des sorties de type PRESCRIPTION (dispensations aux patients).
select
    m.systeme,
    m.id_ligne,
    m.id_mouvement,
    m.type_mouvement,
    m.statut,
    cast(m.mouvement_le as date)    as date_mouvement,
    m.id_site_systeme,
    m.uid_dhis2,
    e.nom                           as etablissement,
    e.region,
    e.district,
    m.id_produit_systeme,
    m.code_produit,
    m.produit,
    m.lot,
    m.sens,
    m.nb_unites,
    m.quantite_signee,
    m.montant_ttc
from {{ ref('int_stock__mouvements') }} as m
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = m.uid_dhis2
where coalesce(m.statut, '') <> 'CANCELLED'
