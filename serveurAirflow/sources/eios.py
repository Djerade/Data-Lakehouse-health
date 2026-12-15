"""Source EIOS (Epidemic Intelligence from Open Sources, OMS) : veille épidémiologique.

L'API d'EIOS est réservée aux partenaires autorisés par l'OMS et sa documentation n'est pas publique :
on utilise le client générique sources/api_json.py, configuré par la variable Airflow
« eios_points_acces » (une entrée par famille), à remplir avec la documentation reçue de l'OMS.

Exemple de variable (à adapter) :
    {"articles": {"chemin": "/api/v1/articles", "cle_liste": "items", "pagination": "page",
                  "param_depuis": "processedSince"}}
"""
from __future__ import annotations

from typing import Final

NOM: Final = "EIOS"
VARIABLE_POINTS_ACCES: Final = "eios_points_acces"
