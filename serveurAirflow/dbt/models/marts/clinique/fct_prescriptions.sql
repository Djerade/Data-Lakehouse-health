-- Prescriptions (MedicationRequest OpenMRS), rattachées à l'établissement de la consultation.
select
    p.id_prescription,
    p.id_patient,
    p.id_rencontre,
    p.id_medicament,
    p.medicament,
    p.statut,
    p.intention,
    cast(p.prescrit_le as date)     as date_prescription,
    c.uid_dhis2,
    e.region,
    e.district
from {{ ref('stg_openmrs__prescriptions') }} as p
left join {{ ref('int_clinique__consultations') }} as c on c.id_rencontre = p.id_rencontre
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = c.uid_dhis2
