-- Indicateurs environnementaux au format long : (date, indicateur, valeur).
-- Earth Engine aujourd'hui ; CHIRPS, ERA5-Land et WorldPop s'y ajouteront quand leurs rasters
-- seront convertis en statistiques par zone (étape Python à ajouter dans Airflow).
select date_image as date_mesure, 'ndvi' as indicateur, ndvi as valeur, zone
from {{ ref('stg_earth_engine__ndvi') }}

union all

select date_image, 'temperature_surface_c', temperature_c, zone
from {{ ref('stg_earth_engine__temperature_surface') }}
