-- Une ligne par option d'une liste d'options (optionSet) : code stocké dans DHIS2 -> libellé affiché.
with source as (
    {{ dernier_chargement(brut('raw_dhis2', 'metadonnees')) }}
),

ensembles as (
    select
        json_extract_scalar(donnees, '$.id')    as uid_ensemble_options,
        json_extract_scalar(donnees, '$.name')  as ensemble_options,
        cast(json_extract(donnees, '$.options') as array(json)) as options
    from source
    where _sous_type = 'optionSets'
)

select
    e.uid_ensemble_options,
    e.ensemble_options,
    json_extract_scalar(o.element, '$.id')                         as uid_option,
    json_extract_scalar(o.element, '$.code')                       as code,
    json_extract_scalar(o.element, '$.name')                       as nom,
    try_cast(json_extract_scalar(o.element, '$.sortOrder') as integer) as ordre
from ensembles as e
cross join unnest(e.options) as o(element)
