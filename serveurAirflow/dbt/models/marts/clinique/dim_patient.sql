-- Patients pseudonymisés des deux systèmes cliniques (un même patient a un id différent par système).
select 'openmrs' as systeme, id_patient, sexe, annee_naissance, region_residence, district_residence
from {{ ref('stg_openmrs__patients') }}

union all

select 'openelis', id_patient, sexe, annee_naissance, region_residence, district_residence
from {{ ref('stg_openelis__patients') }}
