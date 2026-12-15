-- Produits de tous les systèmes de stock, avec un code produit commun :
-- le seed correspondance_produits s'il le précise, sinon le code universel mSupply (Open mSupply).
with tous as (
    select
        'open_msupply'      as systeme,
        id_article          as id_systeme,
        code                as code_systeme,
        nom,
        unite,
        code_universel
    from {{ ref('stg_open_msupply__articles') }}

    union all

    select
        'openlmis',
        id_produit,
        code_produit,
        nom,
        unite_dispensation,
        cast(null as varchar)
    from {{ ref('stg_openlmis__produits') }}
)

select
    t.systeme,
    t.id_systeme,
    t.code_systeme,
    t.nom,
    t.unite,
    coalesce(m.code_produit, t.code_universel)          as code_produit,
    case when m.code_produit is not null then 'manuel'
         when t.code_universel is not null then 'code_universel'
    end                                                  as methode
from tous as t
left join {{ ref('correspondance_produits') }} as m
       on m.systeme = t.systeme and m.id_systeme = t.id_systeme
