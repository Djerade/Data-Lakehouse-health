-- Indicateurs environnementaux moyens par mois (zone d'étude : ZONE_TOGO par défaut).
select
    date_trunc('month', date_mesure)                                as mois,
    zone,
    avg(case when indicateur = 'ndvi' then valeur end)              as ndvi_moyen,
    avg(case when indicateur = 'temperature_surface_c' then valeur end) as temperature_surface_moyenne_c,
    max(case when indicateur = 'temperature_surface_c' then valeur end) as temperature_surface_max_c,
    count(*)                                                        as nb_mesures
from {{ ref('int_climat__indicateurs') }}
where valeur is not null
group by 1, 2
