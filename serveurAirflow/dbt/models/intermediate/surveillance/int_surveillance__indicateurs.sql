-- Valeurs agrégées DHIS2 (dataValueSets) avec libellés et période décodée.
with valeurs as (
    select * from {{ ref('stg_dhis2__valeurs_agregees') }}
),

elements as (
    select uid_element, nom from {{ ref('stg_dhis2__elements_donnees') }}
),

combinaisons as (
    select uid_combinaison, nom from {{ ref('stg_dhis2__combinaisons_categories') }}
)

select
    v.uid_element                                 as uid_donnee,
    e.nom                                         as donnee,
    v.uid_combinaison,
    c.nom                                         as combinaison,
    v.uid_combinaison_attribut,
    v.periode,
    {{ dhis2_type_periode('v.periode') }}         as type_periode,
    cast({{ dhis2_debut_periode('v.periode') }} as date) as debut_periode,
    v.uid_unite                                   as uid_dhis2,
    v.valeur,
    v.valeur_texte,
    v.modifie_le,
    v._charge_le
from valeurs as v
left join elements as e on e.uid_element = v.uid_element
left join combinaisons as c on c.uid_combinaison = v.uid_combinaison
