{{ config(materialized='table', schema='test_dbt') }}

-- Nombre de valeurs agrégées DHIS2 et total, par période
select
    periode,
    count(*)      as nb_valeurs,
    sum(valeur)   as total
from {{ ref('stg_dhis2__valeurs_agregees') }}
group by periode