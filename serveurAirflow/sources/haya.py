"""Source HAYA : API REST JSON, lue avec le client générique sources/api_json.py.

Les points d'accès sont décrits dans la variable Airflow « haya_points_acces » (une entrée par famille),
à remplir avec la documentation de l'API HAYA.

Exemple de variable (à adapter) :
    {"dossiers": {"chemin": "/api/dossiers", "cle_liste": "results", "pagination": "suivant",
                  "cle_suivant": "next", "param_depuis": "modified_since"}}
"""
from __future__ import annotations

from typing import Final

NOM: Final = "HAYA"
VARIABLE_POINTS_ACCES: Final = "haya_points_acces"
