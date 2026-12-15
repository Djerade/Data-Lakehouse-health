{# Table brute raw_<source>.<famille>, ou une table VIDE de même schéma si elle n'existe pas encore.

   Toutes les tables brutes ont le même schéma (chargement/iceberg.py). Une source pas encore
   configurée dans Airflow n'a donc pas de table : sans ce garde-fou, ses modèles staging
   échoueraient et bloqueraient le groupe « transformation » du DAG. Ici, ils sont simplement vides,
   et se remplissent au premier run qui suit le chargement de la source.

   Usage : {{ dernier_chargement(brut('raw_senaite', 'clients')) }} #}
{% macro brut(nom_source, nom_table) %}
    {%- set relation = source(nom_source, nom_table) -%}
    {%- if execute and adapter.get_relation(relation.database, relation.schema, relation.identifier) is none -%}
        {{- log("Table brute absente : " ~ relation ~ " -> modèle vide (source pas encore chargée)", info=true) -}}
        (
            select
                cast(null as varchar) as _source,
                cast(null as varchar) as _famille,
                cast(null as varchar) as _sous_type,
                cast(null as varchar) as _run_id,
                cast(null as varchar) as _fichier,
                cast(null as timestamp(6) with time zone) as _charge_le,
                cast(null as varchar) as donnees
            from (values 1) as vide(x)
            where false
        )
    {%- else -%}
        {{ relation }}
    {%- endif -%}
{% endmacro %}
