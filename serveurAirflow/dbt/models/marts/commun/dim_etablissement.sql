-- Référentiel des établissements : unités d'organisation DHIS2, pivot de tous les domaines.
select
    uid_unite       as uid_dhis2,
    nom,
    code,
    niveau,
    uid_parent,
    uid_niveau_2,
    nom_niveau_2    as region,
    uid_niveau_3,
    nom_niveau_3    as district,
    date_ouverture,
    date_fermeture,
    est_ouvert
from {{ ref('int_referentiel__etablissements') }}
