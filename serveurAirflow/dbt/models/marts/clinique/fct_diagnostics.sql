-- Diagnostics (Condition OpenMRS), rattachés à l'établissement de la consultation.
select
    d.id_condition,
    d.id_patient,
    d.id_rencontre,
    d.code_diagnostic,
    d.diagnostic,
    d.statut_clinique,
    d.statut_verification,
    cast(coalesce(d.enregistre_le, d.debut_le, c.debut_le) as date) as date_diagnostic,
    c.sexe,
    c.age_annees,
    c.uid_dhis2,
    e.region,
    e.district
from {{ ref('stg_openmrs__conditions') }} as d
left join {{ ref('int_clinique__consultations') }} as c on c.id_rencontre = d.id_rencontre
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = c.uid_dhis2
