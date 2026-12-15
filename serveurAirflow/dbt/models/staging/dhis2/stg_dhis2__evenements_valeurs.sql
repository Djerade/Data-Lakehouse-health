-- Une ligne par (événement, élément de données), avec le libellé de l'option quand l'élément
-- utilise une liste d'options (ex. code « REF_HOSP » -> « Référé à l'hôpital »).
-- Attention : value peut contenir du texte libre saisi par les soignants.
with valeurs as (
    select
        e.uid_evenement,
        e.uid_programme,
        e.uid_unite,
        e.survenu_le,
        json_extract_scalar(v.valeur, '$.dataElement')  as uid_element,
        json_extract_scalar(v.valeur, '$.value')        as valeur_texte
    from {{ ref('stg_dhis2__evenements') }} as e
    cross join unnest(cast(json_parse(e.valeurs_json) as array(json))) as v(valeur)
),

elements as (
    select uid_element, uid_ensemble_options from {{ ref('stg_dhis2__elements_donnees') }}
),

options as (
    select uid_ensemble_options, code, nom from {{ ref('stg_dhis2__options') }}
)

select
    v.uid_evenement,
    v.uid_programme,
    v.uid_unite,
    v.survenu_le,
    v.uid_element,
    v.valeur_texte,
    try_cast(v.valeur_texte as double)  as valeur,
    -- Null si l'élément n'a pas de liste d'options (ou valeur à choix multiples, non décodée)
    o.nom                               as valeur_libelle
from valeurs as v
left join elements as d on d.uid_element = v.uid_element
left join options as o
    on o.uid_ensemble_options = d.uid_ensemble_options
   and o.code = v.valeur_texte
