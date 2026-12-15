-- Congés Frappe HR (hors documents annulés), avec établissement de l'agent.
select
    c.id_conge,
    c.id_employe        as id_agent,
    c.type_conge,
    c.debut,
    c.fin,
    c.nb_jours,
    c.statut,
    c.demande_le,
    a.uid_dhis2,
    a.etablissement,
    a.region,
    a.district
from {{ ref('stg_frappe__conges') }} as c
left join {{ ref('dim_agent') }} as a on a.systeme = 'frappe' and a.id_agent = c.id_employe
where coalesce(c.etat_document, 0) <> 2
