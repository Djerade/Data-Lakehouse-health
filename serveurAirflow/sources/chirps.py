"""Client d'extraction CHIRPS v3 (précipitations quotidiennes, Climate Hazards Center, UCSB).

Données publiques, sans compte : un GeoTIFF mondial par jour (~15 Mo), 0,05° de résolution.
Adresse : https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/rnl/<année>/chirps-v3.0.rnl.<AAAA.MM.JJ>.tif
« rnl » : répartition journalière des cumuls pentadaires par ERA5 (disponible depuis 1981).

Les jours sont publiés par lots, avec plusieurs semaines de retard : on ne vise pas une date fixe,
on liste les jours publiés et on télécharge ceux qui manquent (voir jours_publies).

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientChirps() as chirps:
        jours = chirps.jours_publies(2026)
        chirps.telecharger_jour(jours[-1], "/tmp/chirps.tif")
"""
from __future__ import annotations

import logging
import re
from datetime import date
from pathlib import Path
from typing import Final

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

URL_CHIRPS: Final = "https://data.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/rnl"
MOTIF_FICHIER: Final = re.compile(r"chirps-v3\.0\.rnl\.(\d{4})\.(\d{2})\.(\d{2})\.tif\b")


class ClientChirps:
    """Téléchargement des fichiers quotidiens CHIRPS v3 (HTTP public)."""

    def __init__(self, url: str | None = None, *, session: requests.Session | None = None) -> None:
        self._url = (url or URL_CHIRPS).rstrip("/")
        self._session = session or creer_session()

    def __enter__(self) -> ClientChirps:
        return self

    def __exit__(self, *_: object) -> None:
        self._session.close()

    def jours_publies(self, annee: int) -> list[date]:
        """Jours disponibles d'une année, triés (liste du répertoire de l'année ; vide si pas encore publiée)."""
        url = f"{self._url}/{annee}/"
        reponse = self._session.get(url, timeout=DELAIS)
        if reponse.status_code == 404:
            return []
        if not reponse.ok:
            raise ErreurApi("CHIRPS", reponse.status_code, message_erreur(reponse), url)
        return sorted({date(int(a), int(m), int(j)) for a, m, j in MOTIF_FICHIER.findall(reponse.text)})

    def telecharger_jour(self, jour: date, destination: str | Path) -> Path:
        """Télécharge le GeoTIFF d'un jour (en flux, sans tout charger en mémoire)."""
        url = f"{self._url}/{jour.year}/chirps-v3.0.rnl.{jour:%Y.%m.%d}.tif"
        destination = Path(destination)
        with self._session.get(url, stream=True, timeout=DELAIS) as reponse:
            if not reponse.ok:
                raise ErreurApi("CHIRPS", reponse.status_code, message_erreur(reponse), url)
            with destination.open("wb") as fichier:
                for morceau in reponse.iter_content(chunk_size=1 << 20):
                    fichier.write(morceau)
        logger.info("CHIRPS %s : %d octets", jour, destination.stat().st_size)
        return destination
