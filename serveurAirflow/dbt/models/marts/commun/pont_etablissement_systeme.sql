-- Table de passage : identifiant d'un site dans un système -> établissement DHIS2.
-- Sert aussi à repérer les sites pas encore raccordés (voir sites_non_raccordes).
select
    c.systeme,
    c.id_systeme,
    c.uid_dhis2,
    c.methode,
    e.nom       as etablissement,
    e.region,
    e.district
from {{ ref('int_referentiel__correspondances_etablissements') }} as c
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = c.uid_dhis2
