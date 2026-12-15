-- Stock actuel par établissement et produit (lots agrégés), avec alertes de péremption.
select
    systeme,
    id_site_systeme,
    s.uid_dhis2,
    e.nom                                                       as etablissement,
    e.region,
    e.district,
    id_produit_systeme,
    code_produit,
    produit,
    count(*)                                                    as nb_lots,
    sum(unites_disponibles)                                     as unites_disponibles,
    sum(unites_total)                                           as unites_total,
    sum(case when date_peremption < current_date then unites_total else 0 end)                as unites_perimees,
    sum(case when date_peremption between current_date and current_date + interval '90' day
             then unites_total else 0 end)                      as unites_perimant_90j,
    min(case when date_peremption >= current_date then date_peremption end)                   as prochaine_peremption,
    sum(unites_total * prix_achat_unitaire)                     as valeur_stock,
    max(photographie_le)                                        as photographie_le
from {{ ref('int_stock__niveaux') }} as s
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = s.uid_dhis2
group by 1, 2, 3, 4, 5, 6, 7, 8, 9
