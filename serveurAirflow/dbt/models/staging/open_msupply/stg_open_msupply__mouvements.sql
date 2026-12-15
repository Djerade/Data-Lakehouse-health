-- En-têtes des mouvements (invoices) : un mouvement par document. Les lignes sont dans
-- stg_open_msupply__mouvements_lignes.
with source as (
    {{ derniere_version(
        brut('raw_open_msupply', 'mouvements'),
        cle="json_extract_scalar(donnees, '$.id')"
    ) }}
)

select
    json_extract_scalar(donnees, '$.id')                    as id_mouvement,
    _sous_type                                              as id_magasin,
    json_extract_scalar(donnees, '$.invoiceNumber')         as numero,
    json_extract_scalar(donnees, '$.type')                  as type_mouvement,
    json_extract_scalar(donnees, '$.status')                as statut,
    json_extract_scalar(donnees, '$.otherPartyId')          as id_partenaire,
    json_extract_scalar(donnees, '$.otherPartyName')        as partenaire,
    {{ horodatage("json_extract_scalar(donnees, '$.createdDatetime')") }}   as cree_le,
    {{ horodatage("json_extract_scalar(donnees, '$.shippedDatetime')") }}   as expedie_le,
    {{ horodatage("json_extract_scalar(donnees, '$.deliveredDatetime')") }} as livre_le,
    {{ horodatage("json_extract_scalar(donnees, '$.receivedDatetime')") }}  as recu_le,
    {{ horodatage("json_extract_scalar(donnees, '$.verifiedDatetime')") }}  as verifie_le,
    {{ horodatage("json_extract_scalar(donnees, '$.cancelledDatetime')") }} as annule_le,
    -- Texte JSON (et non type json, refusé par Iceberg) : relu avec json_parse dans stg_open_msupply__mouvements_lignes
    json_format(json_extract(donnees, '$.lines.nodes'))     as lignes_json,
    _charge_le
from source
