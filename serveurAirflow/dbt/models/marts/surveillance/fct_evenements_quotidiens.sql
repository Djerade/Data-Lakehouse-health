-- Nombre d'événements tracker DHIS2 par jour, programme, établissement et statut.
select
    cast(ev.survenu_le as date)     as date_evenement,
    ev.uid_programme,
    ev.uid_unite                    as uid_dhis2,
    e.region,
    e.district,
    ev.statut,
    count(*)                        as nb_evenements
from {{ ref('stg_dhis2__evenements') }} as ev
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = ev.uid_unite
group by 1, 2, 3, 4, 5, 6
