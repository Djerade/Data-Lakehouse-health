-- Calendrier commun (2015-2030), avec les formats de période DHIS2 pour les jointures.
with jours as (
    select d as date_jour
    from unnest(sequence(date '2015-01-01', date '2030-12-31', interval '1' day)) as t(d)
)

select
    date_jour,
    year(date_jour)                                              as annee,
    quarter(date_jour)                                           as trimestre,
    month(date_jour)                                             as mois,
    week_of_year(date_jour)                                      as semaine_iso,
    year_of_week(date_jour)                                      as annee_semaine_iso,
    day_of_week(date_jour)                                       as jour_semaine,      -- 1 = lundi
    date_trunc('month', date_jour)                               as debut_mois,
    date_format(cast(date_jour as timestamp), '%Y%m')            as periode_dhis2_mois,     -- ex. 202611
    cast(year(date_jour) as varchar) || 'Q' || cast(quarter(date_jour) as varchar) as periode_dhis2_trimestre,
    cast(year_of_week(date_jour) as varchar) || 'W' || cast(week_of_year(date_jour) as varchar) as periode_dhis2_semaine
from jours
