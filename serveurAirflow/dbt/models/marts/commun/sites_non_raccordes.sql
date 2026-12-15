-- Sites de chaque système qui ne sont pas encore raccordés à un établissement DHIS2 :
-- la liste de travail pour compléter seeds/correspondances/correspondance_etablissements.csv.
with sites as (
    select 'openlmis' as systeme, id_etablissement as id_systeme, code, nom from {{ ref('stg_openlmis__etablissements') }}
    union all
    select 'open_msupply', id_magasin, code, nom from {{ ref('stg_open_msupply__magasins') }}
    union all
    select 'openmrs', id_site, cast(null as varchar), nom from {{ ref('stg_openmrs__sites') }}
    union all
    select 'openelis', id_laboratoire, cast(null as varchar), nom from {{ ref('stg_openelis__laboratoires') }}
    union all
    select 'senaite', uid_client, code_client, nom from {{ ref('stg_senaite__clients') }}
    union all
    select 'ihris', id_site, cast(null as varchar), nom from {{ ref('stg_ihris__sites') }}
    union all
    select 'frappe', id_site, cast(null as varchar), nom from {{ ref('stg_frappe__sites') }}
)

select s.*
from sites as s
where not exists (
    select 1
    from {{ ref('int_referentiel__correspondances_etablissements') }} as c
    where c.systeme = s.systeme and c.id_systeme = s.id_systeme
)
