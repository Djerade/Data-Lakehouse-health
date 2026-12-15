{# Période DHIS2 -> date de début. Formats gérés :
   2026 (année), 2026Q3 (trimestre), 202611 (mois), 2026W45 (semaine ISO), 20261108 (jour).
   NULL pour les autres formats (BiMonth, SixMonth, années financières...). #}
{% macro dhis2_debut_periode(expr) -%}
    case
        when regexp_like({{ expr }}, '^\d{8}$') then try(date_parse({{ expr }}, '%Y%m%d'))
        when regexp_like({{ expr }}, '^\d{6}$') then try(date_parse({{ expr }} || '01', '%Y%m%d'))
        when regexp_like({{ expr }}, '^\d{4}$') then try(date_parse({{ expr }} || '0101', '%Y%m%d'))
        when regexp_like({{ expr }}, '^\d{4}Q[1-4]$') then
            try(date_add('month', (cast(substr({{ expr }}, 6, 1) as integer) - 1) * 3,
                         date_parse(substr({{ expr }}, 1, 4) || '0101', '%Y%m%d')))
        when regexp_like({{ expr }}, '^\d{4}W\d{1,2}$') then
            -- Semaine ISO n : lundi de la semaine qui contient le 4 janvier, plus (n - 1) semaines
            try(date_add('week', cast(substr({{ expr }}, 6) as integer) - 1,
                         date_trunc('week', date_parse(substr({{ expr }}, 1, 4) || '0104', '%Y%m%d'))))
    end
{%- endmacro %}

{# Type de période DHIS2 (jour, semaine, mois, trimestre, annee, autre) #}
{% macro dhis2_type_periode(expr) -%}
    case
        when regexp_like({{ expr }}, '^\d{8}$') then 'jour'
        when regexp_like({{ expr }}, '^\d{4}W\d{1,2}$') then 'semaine'
        when regexp_like({{ expr }}, '^\d{6}$') then 'mois'
        when regexp_like({{ expr }}, '^\d{4}Q[1-4]$') then 'trimestre'
        when regexp_like({{ expr }}, '^\d{4}$') then 'annee'
        else 'autre'
    end
{%- endmacro %}
