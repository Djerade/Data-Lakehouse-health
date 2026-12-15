-- Un identifiant d'un système ne doit être rattaché qu'à un seul établissement DHIS2 / un seul produit.
-- Le test échoue s'il renvoie des lignes : corriger alors le seed (doublon ou conflit avec le
-- rapprochement automatique par code).
select 'etablissement' as referentiel, systeme, id_systeme, count(*) as nb
from {{ ref('int_referentiel__correspondances_etablissements') }}
group by systeme, id_systeme
having count(*) > 1

union all

select 'produit' as referentiel, systeme, id_systeme, count(*) as nb
from {{ ref('correspondance_produits') }}
group by systeme, id_systeme
having count(*) > 1
