-- Effectifs actifs par établissement, poste et sexe (photographie du dernier run).
select
    systeme,
    uid_dhis2,
    etablissement,
    region,
    district,
    poste,
    categorie,
    sexe,
    count(*)        as nb_agents
from {{ ref('dim_agent') }}
where est_actif
group by 1, 2, 3, 4, 5, 6, 7, 8
