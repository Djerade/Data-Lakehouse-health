-- Valeurs agrégées DHIS2 par élément, désagrégation, période et établissement, avec région et district.
select
    i.uid_donnee,
    i.donnee,
    i.uid_combinaison,
    i.combinaison,
    i.uid_combinaison_attribut,
    i.periode,
    i.type_periode,
    i.debut_periode,
    i.uid_dhis2,
    e.nom           as etablissement,
    e.region,
    e.district,
    i.valeur
from {{ ref('int_surveillance__indicateurs') }} as i
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = i.uid_dhis2
