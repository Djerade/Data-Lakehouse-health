-- Présences Frappe HR validées, comptées par mois, employé et statut.
select
    date_trunc('month', p.date_presence)    as mois,
    p.id_employe                            as id_agent,
    a.uid_dhis2,
    a.etablissement,
    p.statut,
    count(*)                                as nb_jours
from {{ ref('stg_frappe__presences') }} as p
left join {{ ref('dim_agent') }} as a on a.systeme = 'frappe' and a.id_agent = p.id_employe
where p.etat_document = 1
group by 1, 2, 3, 4, 5
