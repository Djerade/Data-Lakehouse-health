{{ config(properties={"partitioning": "ARRAY['month(date_consultation)']"}) }}

-- Consultations (rencontres OpenMRS), une ligne par rencontre.
select
    c.id_rencontre,
    c.id_visite,
    c.id_patient,
    c.sexe,
    c.age_annees,
    case
        when c.age_annees is null then 'inconnu'
        when c.age_annees < 1 then '0-11 mois'
        when c.age_annees < 5 then '1-4 ans'
        when c.age_annees < 15 then '5-14 ans'
        when c.age_annees < 25 then '15-24 ans'
        when c.age_annees < 50 then '25-49 ans'
        else '50 ans et plus'
    end                                 as tranche_age,
    c.type_rencontre,
    c.statut,
    cast(c.debut_le as date)            as date_consultation,
    c.debut_le,
    c.site_openmrs,
    c.uid_dhis2,
    e.nom                               as etablissement,
    e.region,
    e.district
from {{ ref('int_clinique__consultations') }} as c
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = c.uid_dhis2
