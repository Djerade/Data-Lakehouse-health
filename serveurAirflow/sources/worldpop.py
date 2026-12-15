"""Client d'extraction WorldPop (population maillée à 100 m, université de Southampton).

Données publiques, sans compte. L'API REST décrit les jeux de données et donne l'adresse des fichiers :
    https://hub.worldpop.org/rest/data/pop/<jeu>?iso3=TGO -> [{popyear, files: [<GeoTIFF>]}, ...]
Jeu par défaut : G2_CN_POP_R25A_100m (« Global 2 », version R2025A, population contrainte aux zones bâties,
estimations et projections 2015-2030).

Donnée annuelle : la tâche Airflow ne télécharge une année qu'une fois.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientWorldPop() as worldpop:
        annees = worldpop.fichiers("TGO")            # {2015: "https://...tif", ..., 2030: ...}
        worldpop.telecharger(annees[2026], "/tmp/tgo_2026.tif")
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Final

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

URL_WORLDPOP: Final = "https://hub.worldpop.org/rest/data/pop"
JEU_DEFAUT: Final = "G2_CN_POP_R25A_100m"


class ClientWorldPop:
    """Liste et téléchargement des rasters de population WorldPop."""

    def __init__(self, url: str | None = None, *, session: requests.Session | None = None) -> None:
        self._url = (url or URL_WORLDPOP).rstrip("/")
        self._session = session or creer_session()

    def __enter__(self) -> ClientWorldPop:
        return self

    def __exit__(self, *_: object) -> None:
        self._session.close()

    def fichiers(self, iso3: str, jeu: str = JEU_DEFAUT) -> dict[int, str]:
        """Année -> adresse du GeoTIFF, pour un pays (code ISO3, ex. TGO) et un jeu de données."""
        url = f"{self._url}/{jeu}"
        reponse = self._session.get(url, params={"iso3": iso3.upper()}, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("WorldPop", reponse.status_code, message_erreur(reponse), url)
        return {
            int(element["popyear"]): next(f for f in element["files"] if f.lower().endswith(".tif"))
            for element in reponse.json().get("data", [])
            if element.get("popyear") and any(f.lower().endswith(".tif") for f in element.get("files", []))
        }

    def telecharger(self, url_fichier: str, destination: str | Path) -> Path:
        """Télécharge un GeoTIFF (en flux)."""
        destination = Path(destination)
        with self._session.get(url_fichier, stream=True, timeout=DELAIS) as reponse:
            if not reponse.ok:
                raise ErreurApi("WorldPop", reponse.status_code, message_erreur(reponse), url_fichier)
            with destination.open("wb") as fichier:
                for morceau in reponse.iter_content(chunk_size=1 << 20):
                    fichier.write(morceau)
        logger.info("WorldPop %s : %d octets", url_fichier.rsplit("/", 1)[-1], destination.stat().st_size)
        return destination
