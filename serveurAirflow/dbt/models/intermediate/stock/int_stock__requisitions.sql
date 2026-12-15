-- Réquisitions (commandes des établissements) d'OpenLMIS et d'Open mSupply, en-têtes.
with openlmis as (
    select
        'openlmis'                      as systeme,
        r.id_requisition,
        r.id_etablissement              as id_site_systeme,
        pg.nom                          as programme,
        r.statut,
        r.est_urgente,
        r.debut_periode,
        r.fin_periode,
        r.creee_le
    from {{ ref('stg_openlmis__requisitions') }} as r
    left join {{ ref('stg_openlmis__programmes') }} as pg on pg.id_programme = r.id_programme
),

open_msupply as (
    select
        'open_msupply',
        id_requisition,
        id_magasin,
        programme,
        statut,
        est_urgente,
        cast(null as date),
        cast(null as date),
        creee_le
    from {{ ref('stg_open_msupply__requisitions') }}
),

toutes as (
    select * from openlmis
    union all
    select * from open_msupply
)

select
    t.*,
    c.uid_dhis2
from toutes as t
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = t.systeme and c.id_systeme = t.id_site_systeme
