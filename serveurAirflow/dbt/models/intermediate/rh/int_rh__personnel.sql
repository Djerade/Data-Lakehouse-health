-- Personnel des deux systèmes RH : iHRIS (personnel de santé) et Frappe HR (administration),
-- raccordé à l'établissement DHIS2 de son affectation actuelle.
with affectation_ihris as (
    -- Affectation actuelle d'un agent : le poste actif le plus récent
    select *
    from (
        select
            p.*,
            row_number() over (
                partition by p.id_agent
                order by coalesce(p.est_actif, true) desc, p.debut desc nulls last
            ) as rang
        from {{ ref('stg_ihris__postes') }} as p
        where p.fin is null or p.fin >= current_date
    )
    where rang = 1
),

ihris as (
    select
        'ihris'                                     as systeme,
        a.id_agent,
        lower(a.sexe)                               as sexe,
        a.annee_naissance,
        coalesce(a.est_actif, true)                 as est_actif,
        coalesce(af.poste, a.qualification)         as poste,
        a.qualification                             as categorie,
        af.id_site                                  as id_site_systeme,
        af.debut                                    as date_embauche
    from {{ ref('stg_ihris__personnel') }} as a
    left join affectation_ihris as af on af.id_agent = a.id_agent
),

frappe as (
    select
        'frappe',
        e.id_employe,
        lower(e.sexe),
        e.annee_naissance,
        e.statut = 'Active',
        e.poste,
        e.departement,
        e.site,
        e.date_embauche
    from {{ ref('stg_frappe__employes') }} as e
),

tous as (
    select * from ihris
    union all
    select * from frappe
)

select
    t.*,
    c.uid_dhis2
from tous as t
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = t.systeme and c.id_systeme = t.id_site_systeme
