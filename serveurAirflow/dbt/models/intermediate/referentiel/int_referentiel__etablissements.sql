-- Unités d'organisation DHIS2 avec leur rattachement hiérarchique.
-- chemin = /uid_niveau1/uid_niveau2/uid_niveau3/... ; l'élément 1 est vide (le chemin commence par /).
-- Hiérarchie supposée : niveau 1 pays, niveau 2 région, niveau 3 district. À vérifier dans votre DHIS2.
with unites as (
    select * from {{ ref('stg_dhis2__unites_organisation') }}
),

avec_niveaux as (
    select
        u.*,
        element_at(split(u.chemin, '/'), 3) as uid_niveau_2,
        element_at(split(u.chemin, '/'), 4) as uid_niveau_3
    from unites as u
)

select
    a.uid_unite,
    a.nom,
    a.code,
    a.niveau,
    a.uid_parent,
    a.uid_niveau_2,
    n2.nom                                                         as nom_niveau_2,
    a.uid_niveau_3,
    n3.nom                                                         as nom_niveau_3,
    a.date_ouverture,
    a.date_fermeture,
    a.date_fermeture is null or a.date_fermeture > current_date    as est_ouvert,
    a.modifie_le
from avec_niveaux as a
left join unites as n2 on n2.uid_unite = a.uid_niveau_2
left join unites as n3 on n3.uid_unite = a.uid_niveau_3
