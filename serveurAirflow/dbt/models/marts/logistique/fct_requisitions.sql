-- Réquisitions (OpenLMIS + Open mSupply) avec établissement DHIS2.
select
    r.systeme,
    r.id_requisition,
    r.programme,
    r.statut,
    r.est_urgente,
    r.debut_periode,
    r.fin_periode,
    cast(r.creee_le as date)        as date_creation,
    r.id_site_systeme,
    r.uid_dhis2,
    e.nom                           as etablissement,
    e.region,
    e.district
from {{ ref('int_stock__requisitions') }} as r
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = r.uid_dhis2
