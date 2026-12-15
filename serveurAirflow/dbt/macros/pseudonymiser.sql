{# Identifiant pseudonymisé : SHA-256(sel || identifiant), en hexadécimal.

   Le sel vient de la variable d'environnement DBT_SEL_PSEUDO (fichier .env, jamais dans le code).
   Même sel = mêmes pseudonymes d'un run à l'autre : les jointures entre tables restent possibles,
   mais on ne retrouve pas l'identifiant d'origine sans le sel. Changer le sel change TOUS les pseudonymes.

   Les modèles qui l'utilisent sont matérialisés en table (dbt_project.yml) : une vue exposerait
   le sel dans sa définition. #}
{% macro pseudonymiser(expr) -%}
    {%- set sel = env_var('DBT_SEL_PSEUDO', '') -%}
    {%- if not sel and execute -%}
        {{- log("ATTENTION : DBT_SEL_PSEUDO non défini, pseudonymisation avec un sel par défaut", info=true) -}}
    {%- endif -%}
    case when {{ expr }} is null then null
         else lower(to_hex(sha256(to_utf8(concat('{{ sel or "sel-par-defaut-a-changer" }}', {{ expr }})))))
    end
{%- endmacro %}
