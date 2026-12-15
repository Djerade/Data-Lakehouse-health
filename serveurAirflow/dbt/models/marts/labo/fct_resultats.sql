{{ config(properties={"partitioning": "ARRAY['month(date_resultat)']"}) }}

-- Résultats de laboratoire (OpenELIS + SENAITE), une ligne par résultat.
select
    r.systeme,
    r.id_resultat,
    r.id_echantillon,
    r.id_patient,
    r.code_analyse,
    r.analyse,
    r.type_echantillon,
    r.valeur_texte,
    r.valeur_numerique,
    r.unite,
    r.statut,
    r.statut_commun,
    r.recu_le,
    r.resultat_le,
    r.valide_le,
    cast(coalesce(r.resultat_le, r.recu_le) as date) as date_resultat,
    r.delai_rendu_heures,
    r.uid_dhis2,
    e.nom       as etablissement,
    e.region,
    e.district
from {{ ref('int_labo__resultats') }} as r
left join {{ ref('dim_etablissement') }} as e on e.uid_dhis2 = r.uid_dhis2
