-- Métadonnées des documents. Les comptes utilisateurs (createdByUser...) ne sont pas repris.
with source as (
    {{ derniere_version(
        brut('raw_alfresco', 'documents'),
        cle="json_extract_scalar(donnees, '$.id')",
        ordre="json_extract_scalar(donnees, '$.modifiedAt') desc, _charge_le desc"
    ) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_document,
    json_extract_scalar(donnees, '$.name')                  as nom,
    json_extract_scalar(donnees, '$.parentId')              as id_dossier,
    json_extract_scalar(donnees, '$.path.name')             as chemin,
    json_extract_scalar(donnees, '$.nodeType')              as type_noeud,
    json_extract_scalar(donnees, '$.content.mimeType')      as type_mime,
    json_extract_scalar(donnees, '$.content.mimeTypeName')  as format,
    try_cast(json_extract_scalar(donnees, '$.content.sizeInBytes') as bigint) as taille_octets,
    {{ horodatage("json_extract_scalar(donnees, '$.createdAt')") }}  as cree_le,
    {{ horodatage("json_extract_scalar(donnees, '$.modifiedAt')") }} as modifie_le,
    _charge_le
from source
