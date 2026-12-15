-- Volumétrie des documents Alfresco par mois de création, dossier de premier niveau et format.
select
    date_trunc('month', cree_le)                                    as mois,
    -- chemin = /Company Home/Sites/<site>/... : on garde les 4 premiers niveaux
    array_join(slice(split(chemin, '/'), 1, 5), '/')                as dossier,
    coalesce(format, type_mime)                                     as format,
    count(*)                                                        as nb_documents,
    sum(taille_octets) / 1048576.0                                  as taille_mo
from {{ ref('stg_alfresco__documents') }}
group by 1, 2, 3
