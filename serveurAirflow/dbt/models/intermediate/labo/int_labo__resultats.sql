-- Résultats de laboratoire des deux LIMS (OpenELIS, SENAITE) dans un schéma commun,
-- raccordés à l'établissement DHIS2. statut_commun : valide, en_cours, annule, autre.
with openelis as (
    select
        'openelis'                                  as systeme,
        r.id_resultat,
        r.id_echantillon,
        r.id_patient,
        r.code_analyse,
        r.analyse,
        e.type_echantillon,
        r.valeur_texte,
        r.valeur_numerique,
        r.unite,
        r.statut,
        case
            when r.statut in ('final', 'amended', 'corrected') then 'valide'
            when r.statut in ('registered', 'preliminary') then 'en_cours'
            when r.statut in ('cancelled', 'entered-in-error') then 'annule'
            else 'autre'
        end                                         as statut_commun,
        e.preleve_le,
        e.recu_le,
        coalesce(r.effectue_le, r.emis_le)          as resultat_le,
        case when r.statut in ('final', 'amended', 'corrected') then r.emis_le end as valide_le,
        r.id_laboratoire                            as id_site_systeme
    from {{ ref('stg_openelis__resultats') }} as r
    left join {{ ref('stg_openelis__echantillons') }} as e on e.id_echantillon = r.id_echantillon
),

senaite as (
    select
        'senaite'                                   as systeme,
        a.uid_analyse,
        a.uid_echantillon,
        cast(null as varchar),                      -- pas de patient : données masquées côté SENAITE
        a.code_analyse,
        a.analyse,
        e.type_echantillon,
        a.valeur_texte,
        a.valeur_numerique,
        a.unite,
        a.statut,
        case
            when a.statut in ('verified', 'published') then 'valide'
            when a.statut in ('registered', 'unassigned', 'assigned', 'to_be_verified') then 'en_cours'
            when a.statut in ('retracted', 'rejected', 'cancelled', 'invalid') then 'annule'
            else 'autre'
        end,
        e.preleve_le,
        e.recu_le,
        a.resultat_le,
        a.verifie_le,
        e.uid_client
    from {{ ref('stg_senaite__analyses') }} as a
    left join {{ ref('stg_senaite__echantillons') }} as e on e.uid_echantillon = a.uid_echantillon
),

tous as (
    select * from openelis
    union all
    select * from senaite
)

select
    t.*,
    c.uid_dhis2,
    -- Délai de rendu : de la réception de l'échantillon au résultat (en heures)
    case when t.recu_le is not null and t.resultat_le >= t.recu_le
         then date_diff('minute', t.recu_le, t.resultat_le) / 60.0 end as delai_rendu_heures
from tous as t
left join {{ ref('int_referentiel__correspondances_etablissements') }} as c
       on c.systeme = t.systeme and c.id_systeme = t.id_site_systeme
