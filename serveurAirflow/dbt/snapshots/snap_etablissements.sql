{# Historique des établissements DHIS2 (ouverture, fermeture, changement de rattachement, de nom).
   Chaque run de dbt snapshot ajoute une version quand une de ces colonnes change :
   dbt_valid_from / dbt_valid_to donnent la période de validité de chaque version. #}
{% snapshot snap_etablissements %}
{{
    config(
        target_schema='snapshots',
        unique_key='uid_unite',
        strategy='check',
        check_cols=['nom', 'code', 'niveau', 'uid_parent', 'date_ouverture', 'date_fermeture'],
    )
}}

select uid_unite, nom, code, niveau, uid_parent, date_ouverture, date_fermeture
from {{ ref('stg_dhis2__unites_organisation') }}

{% endsnapshot %}
