-- Délai de rendu des résultats validés, par mois, établissement et analyse.
select
    date_trunc('month', date_resultat)                      as mois,
    systeme,
    uid_dhis2,
    etablissement,
    region,
    district,
    code_analyse,
    analyse,
    count(*)                                                as nb_resultats,
    count(delai_rendu_heures)                               as nb_avec_delai,
    avg(delai_rendu_heures)                                 as delai_moyen_heures,
    approx_percentile(delai_rendu_heures, 0.5)              as delai_median_heures,
    approx_percentile(delai_rendu_heures, 0.9)              as delai_p90_heures,
    count_if(delai_rendu_heures <= 24)                      as nb_rendus_24h
from {{ ref('fct_resultats') }}
where statut_commun = 'valide'
group by 1, 2, 3, 4, 5, 6, 7, 8
