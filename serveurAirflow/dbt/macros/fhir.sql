{# Outils communs aux sources FHIR R4 : OpenMRS/Bahmni, OpenELIS, iHRIS.
   Les ressources sont dans la colonne « donnees » des tables brutes (une ressource par ligne). #}

{# Table brute FHIR, dédoublonnée : dernière version de chaque ressource (extraction incrémentale) #}
{% macro fhir_source(nom_source, nom_table) -%}
    {{ derniere_version(
        brut(nom_source, nom_table),
        cle="json_extract_scalar(donnees, '$.id')",
        ordre="json_extract_scalar(donnees, '$.meta.lastUpdated') desc, _charge_le desc"
    ) }}
{%- endmacro %}

{# Identifiant cible d'une Reference : {"reference": "Patient/abc"} -> 'abc' #}
{% macro fhir_ref(chemin) -%}
    regexp_extract(json_extract_scalar(donnees, '{{ chemin }}.reference'), '([^/]+)$', 1)
{%- endmacro %}

{# Code d'un CodeableConcept (premier coding) #}
{% macro fhir_code(chemin) -%}
    json_extract_scalar(donnees, '{{ chemin }}.coding[0].code')
{%- endmacro %}

{# Libellé d'un CodeableConcept : le texte, sinon le display du premier coding #}
{% macro fhir_libelle(chemin) -%}
    coalesce(
        json_extract_scalar(donnees, '{{ chemin }}.text'),
        json_extract_scalar(donnees, '{{ chemin }}.coding[0].display')
    )
{%- endmacro %}

{# Valeur d'une Observation, en texte, quel que soit son type value[x] #}
{% macro fhir_valeur_texte() -%}
    coalesce(
        json_extract_scalar(donnees, '$.valueQuantity.value'),
        json_extract_scalar(donnees, '$.valueString'),
        json_extract_scalar(donnees, '$.valueCodeableConcept.text'),
        json_extract_scalar(donnees, '$.valueCodeableConcept.coding[0].display'),
        json_extract_scalar(donnees, '$.valueBoolean'),
        json_extract_scalar(donnees, '$.valueInteger'),
        json_extract_scalar(donnees, '$.valueDateTime')
    )
{%- endmacro %}

{# Valeur numérique d'une Observation (valueQuantity ou valueInteger) #}
{% macro fhir_valeur_numerique() -%}
    coalesce(
        try_cast(json_extract_scalar(donnees, '$.valueQuantity.value') as double),
        try_cast(json_extract_scalar(donnees, '$.valueInteger') as double)
    )
{%- endmacro %}
