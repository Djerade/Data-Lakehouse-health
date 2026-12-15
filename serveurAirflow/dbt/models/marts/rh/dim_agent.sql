-- Agents des deux systèmes RH (iHRIS, Frappe HR), sans nom, avec établissement DHIS2 d'affectation.
select
    p.systeme,
    p.id_agent,
    p.sexe,
    p.annee_naissance,
    p.est_actif,
    p.poste,
    p.categorie,
    p.date_embauche,
    p.id_site_systeme,
    p.uid_dhis2,
    e.nom       as etablissement,
    e.region,
    e.district
from {{ ref('int_rh__personnel') }} as p
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = p.uid_dhis2
