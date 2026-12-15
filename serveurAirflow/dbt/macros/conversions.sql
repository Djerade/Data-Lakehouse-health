{# Conversions de texte JSON communes à toutes les sources. NULL si la valeur est absente ou illisible. #}

{# Texte -> timestamp with time zone, quel que soit le format de la source :
   - ISO 8601 (FHIR, DHIS2, Senaite, OpenLMIS, Open mSupply) : 2026-11-08T10:15:00Z, 2026-11-08 ;
   - « AAAA-MM-JJ HH:MM:SS.ffffff » sans fuseau (Frappe), lu en UTC ;
   - « 2026-11-08T10:15:00.000+0000 » (Alfresco).
   Résultat en timestamp(6) : Iceberg refuse la précision 3 que renvoient from_iso8601_timestamp
   et parse_datetime, même dans une vue. #}
{% macro horodatage(expr) -%}
    cast(coalesce(
        try(from_iso8601_timestamp({{ expr }})),
        try(with_timezone(cast({{ expr }} as timestamp(6)), 'UTC')),
        try(parse_datetime({{ expr }}, 'yyyy-MM-dd''T''HH:mm:ss.SSSZ'))
    ) as timestamp(6) with time zone)
{%- endmacro %}

{# Texte -> date (les 10 premiers caractères : AAAA-MM-JJ) #}
{% macro date_texte(expr) -%}
    try(cast(substr({{ expr }}, 1, 10) as date))
{%- endmacro %}

{# Texte -> nombre décimal #}
{% macro nombre(expr) -%}
    try_cast({{ expr }} as double)
{%- endmacro %}

{# Texte -> booléen (true/false, 1/0) #}
{% macro booleen(expr) -%}
    case lower(cast({{ expr }} as varchar))
        when 'true' then true when '1' then true
        when 'false' then false when '0' then false
    end
{%- endmacro %}
