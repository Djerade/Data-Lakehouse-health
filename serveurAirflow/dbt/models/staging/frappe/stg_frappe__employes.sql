-- Employés, sans nom ni coordonnées (on garde l'identifiant Frappe, ex. HR-EMP-00001).
with source as (
    {{ frappe_source('employes') }}
)

select
    json_extract_scalar(donnees, '$.name')                  as id_employe,
    json_extract_scalar(donnees, '$.gender')                as sexe,
    year({{ date_texte("json_extract_scalar(donnees, '$.date_of_birth')") }}) as annee_naissance,
    json_extract_scalar(donnees, '$.status')                as statut,
    json_extract_scalar(donnees, '$.company')               as societe,
    json_extract_scalar(donnees, '$.department')            as departement,
    json_extract_scalar(donnees, '$.designation')           as poste,
    json_extract_scalar(donnees, '$.branch')                as site,
    json_extract_scalar(donnees, '$.employment_type')       as type_contrat,
    {{ date_texte("json_extract_scalar(donnees, '$.date_of_joining')") }} as date_embauche,
    {{ date_texte("json_extract_scalar(donnees, '$.relieving_date')") }}  as date_depart,
    {{ horodatage("json_extract_scalar(donnees, '$.modified')") }}        as modifie_le,
    _charge_le
from source
