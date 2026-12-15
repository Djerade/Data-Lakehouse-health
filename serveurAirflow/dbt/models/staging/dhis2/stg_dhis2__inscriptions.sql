-- Inscriptions (enrollments) des personnes suivies dans les programmes, personne pseudonymisée.
-- Dernière version de chaque inscription sur tout l'historique brut ; suppressions retirées.
-- En TABLE : le sel de pseudonymisation n'apparaît pas dans une définition de vue.
{{ config(materialized='table', tags=['nominatif']) }}

with inscriptions as (
    select
        json_extract_scalar(s.donnees, '$.trackedEntity')   as uid_entite_suivie,
        i.inscription,
        s._charge_le
    from {{ brut('raw_dhis2', 'entites_suivies') }} as s
    cross join unnest(cast(json_extract(s.donnees, '$.enrollments') as array(json))) as i(inscription)
),

dernieres as (
    select
        *,
        row_number() over (
            partition by json_extract_scalar(inscription, '$.enrollment')
            order by json_extract_scalar(inscription, '$.updatedAt') desc, _charge_le desc
        ) as _rang
    from inscriptions
)

select
    json_extract_scalar(inscription, '$.enrollment')       as uid_inscription,
    {{ pseudonymiser('uid_entite_suivie') }}               as id_personne,
    json_extract_scalar(inscription, '$.program')          as uid_programme,
    json_extract_scalar(inscription, '$.orgUnit')          as uid_unite,
    json_extract_scalar(inscription, '$.status')           as statut,
    {{ horodatage("json_extract_scalar(inscription, '$.enrolledAt')") }} as inscrit_le,
    {{ horodatage("json_extract_scalar(inscription, '$.occurredAt')") }} as survenu_le,
    {{ horodatage("json_extract_scalar(inscription, '$.updatedAt')") }}  as modifie_le,
    _charge_le
from dernieres
where _rang = 1
  and not coalesce(try_cast(json_extract_scalar(inscription, '$.deleted') as boolean), false)
