-- Une ligne par (jeu de données, élément de données) : quels éléments appartiennent à quel formulaire.
-- Un même élément peut figurer dans plusieurs jeux de données.
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
),

jeux as (
    select
        json_extract_scalar(donnees, '$.id')  as uid_jeu_donnees,
        cast(json_extract(donnees, '$.dataSetElements') as array(json)) as elements
    from source
    where _sous_type = 'dataSets'
)

select
    j.uid_jeu_donnees,
    json_extract_scalar(e.element, '$.dataElement.id')  as uid_element
from jeux as j
cross join unnest(j.elements) as e(element)
