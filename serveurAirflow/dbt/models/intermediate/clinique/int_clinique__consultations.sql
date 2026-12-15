-- Rencontres OpenMRS raccordées à l'établissement DHIS2, avec le profil (pseudonymisé) du patient.
select
    r.id_rencontre,
    r.id_visite,
    r.id_patient,
    p.sexe,
    case when p.annee_naissance is not null and r.debut_le is not null
         then year(r.debut_le) - p.annee_naissance end           as age_annees,
    r.type_rencontre,
    r.classe,
    r.statut,
    r.debut_le,
    r.fin_le,
    r.id_site                                                     as id_site_openmrs,
    s.nom                                                         as site_openmrs,
    c.uid_dhis2
from {{ ref('stg_openmrs__rencontres') }} as r
left join {{ ref('stg_openmrs__patients') }} as p on p.id_patient = r.id_patient
left join {{ ref('stg_openmrs__sites') }} as s on s.id_site = r.id_site
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = 'openmrs' and c.id_systeme = r.id_site
