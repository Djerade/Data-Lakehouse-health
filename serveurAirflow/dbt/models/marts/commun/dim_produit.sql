-- Produits de santé de tous les systèmes de stock. code_produit = code commun (NULL tant qu'il
-- n'est pas renseigné : voir seeds/correspondances/correspondance_produits.csv).
select
    systeme,
    id_systeme      as id_produit_systeme,
    code_systeme,
    nom,
    unite,
    code_produit,
    methode
from {{ ref('int_referentiel__produits') }}
