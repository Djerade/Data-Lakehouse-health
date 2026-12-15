"""Client d'extraction Copernicus Climate Data Store (CDS) : ERA5-Land, via l'API officielle (cdsapi).

API : https://cds.climate.copernicus.eu/api, jeton d'accès personnel (page « Your profile » du CDS).
Prérequis : accepter une fois la licence du jeu de données sur son formulaire de téléchargement
(sinon le CDS refuse la requête avec un message explicite).

Les données sont des grilles météo (NetCDF), pas du JSON : elles vont dans le data lake telles quelles,
la conversion en tables se fait ensuite (xarray, ou ClickHouse/Trino sur des fichiers Parquet).

Une requête CDS passe par une file d'attente : quelques minutes à quelques heures selon la charge.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientCopernicus("https://cds.climate.copernicus.eu/api", "jeton") as cds:
        cds.telecharger_era5_land(date(2026, 11, 1), ["2m_temperature"], ZONE_TOGO, "/tmp/era5.nc")
"""
from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date
from pathlib import Path
from typing import Any, Final

logger = logging.getLogger(__name__)

URL_CDS: Final = "https://cds.climate.copernicus.eu/api"
JEU_ERA5_LAND: Final = "reanalysis-era5-land"

# Zone [Nord, Ouest, Sud, Est] en degrés : le Togo avec une petite marge
ZONE_TOGO: Final = (11.2, -0.2, 6.0, 1.9)
VARIABLES_DEFAUT: Final = ("2m_temperature", "total_precipitation")
HEURES: Final = tuple(f"{h:02d}:00" for h in range(24))

# ERA5-Land est publié avec environ 5 jours de retard : on vise une journée plus ancienne
DELAI_PUBLICATION_JOURS: Final = 6


class ClientCopernicus:
    """Téléchargement de données du CDS, authentifié par jeton d'accès personnel."""

    def __init__(self, url: str | None, jeton: str, *, client: Any | None = None) -> None:
        if not jeton:
            raise ValueError("Le jeton d'accès Copernicus CDS est obligatoire.")
        if client is None:
            import cdsapi  # importé ici : seul ce client en a besoin

            client = cdsapi.Client(url=url or URL_CDS, key=jeton, quiet=True, progress=False)
        self._client = client

    def __enter__(self) -> ClientCopernicus:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def telecharger_era5_land(
        self,
        jour: date,
        variables: Sequence[str],
        zone: Sequence[float],
        destination: str | Path,
    ) -> Path:
        """Les 24 valeurs horaires d'une journée, sur une zone, dans un fichier NetCDF."""
        if not variables:
            raise ValueError("Au moins une variable ERA5-Land est obligatoire.")
        if len(zone) != 4:
            raise ValueError("La zone doit être [Nord, Ouest, Sud, Est].")
        requete = {
            "variable": list(variables),
            "year": f"{jour.year}",
            "month": f"{jour.month:02d}",
            "day": f"{jour.day:02d}",
            "time": list(HEURES),
            "area": list(zone),
            "data_format": "netcdf",
            "download_format": "unarchived",
        }
        destination = Path(destination)
        logger.info("Copernicus ERA5-Land %s : %s", jour, ", ".join(variables))
        self._client.retrieve(JEU_ERA5_LAND, requete, str(destination))
        return destination
