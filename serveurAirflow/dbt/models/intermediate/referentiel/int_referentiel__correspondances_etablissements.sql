-- Identifiant d'un site dans un système -> unité d'organisation DHIS2 (le pivot).
-- 1. le seed correspondance_etablissements (saisie manuelle), prioritaire ;
-- 2. rapprochement automatique par CODE identique (OpenLMIS, Open mSupply), si le code DHIS2 est unique ;
-- 3. DHIS2 lui-même (identité), pour que tous les systèmes passent par la même table.
with codes_dhis2 as (
    select upper(trim(code)) as code, min(uid_unite) as uid_unite
    from {{ ref('stg_dhis2__unites_organisation') }}
    where code is not null
    group by upper(trim(code))
    having count(*) = 1
),

manuel as (
    select systeme, id_systeme, uid_dhis2, 'manuel' as methode
    from {{ ref('correspondance_etablissements') }}
),

automatique as (
    select 'openlmis' as systeme, e.id_etablissement as id_systeme, d.uid_unite as uid_dhis2, 'code' as methode
    from {{ ref('stg_openlmis__etablissements') }} as e
    join codes_dhis2 as d on d.code = upper(trim(e.code))

    union all

    select 'open_msupply', m.id_magasin, d.uid_unite, 'code'
    from {{ ref('stg_open_msupply__magasins') }} as m
    join codes_dhis2 as d on d.code = upper(trim(m.code))
),

identite as (
    select 'dhis2' as systeme, uid_unite as id_systeme, uid_unite as uid_dhis2, 'identite' as methode
    from {{ ref('stg_dhis2__unites_organisation') }}
)

select * from manuel

union all

select a.*
from automatique as a
where not exists (
    select 1 from manuel as m where m.systeme = a.systeme and m.id_systeme = a.id_systeme
)

union all

select * from identite
