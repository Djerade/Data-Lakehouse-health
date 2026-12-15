"""Client d'extraction Google Earth Engine : statistiques par zone sur des collections d'images satellite.

Au lieu de télécharger des images, on fait calculer à Earth Engine la MOYENNE d'une bande sur la zone,
image par image : le résultat est un petit tableau JSON (date, valeur), chargé dans Iceberg comme les
autres sources.

Authentification : compte de service Google Cloud, enregistré pour Earth Engine, avec sa clé JSON.
Prérequis : pip install earthengine-api (installé dans l'image Airflow).

Familles par défaut (surchargeables) :
- ndvi                : indice de végétation MODIS 16 jours (MOD13Q1, 250 m) ;
- temperature_surface : température de surface de jour MODIS 8 jours (MOD11A2, 1 km).
Les valeurs sont brutes : valeur réelle = valeur x facteur (NDVI x 0,0001 ; LST x 0,02 en kelvins).

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientEarthEngine(open("cle.json").read()) as gee:
        lignes = gee.statistiques(FAMILLES_DEFAUT["ndvi"], ZONE_TOGO, date(2026, 1, 1), date(2026, 3, 1))
"""
from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import date
from typing import Any, Final

logger = logging.getLogger(__name__)

Document = dict[str, Any]

# Famille -> paramètres : collection, bande, échelle de calcul (m), facteur d'échelle des valeurs
FAMILLES_DEFAUT: Final[Mapping[str, Mapping[str, Any]]] = {
    "ndvi": {"collection": "MODIS/061/MOD13Q1", "bande": "NDVI", "echelle": 250, "facteur": 0.0001},
    "temperature_surface": {"collection": "MODIS/061/MOD11A2", "bande": "LST_Day_1km", "echelle": 1000, "facteur": 0.02},
}


class ClientEarthEngine:
    """Accès à Earth Engine avec la clé JSON d'un compte de service."""

    def __init__(self, cle_json: str, *, projet: str | None = None, module_ee: Any | None = None) -> None:
        if not cle_json:
            raise ValueError("La clé JSON du compte de service Earth Engine est obligatoire.")
        try:
            cle = json.loads(cle_json)
        except ValueError as erreur:
            raise ValueError("La clé du compte de service n'est pas un JSON valide.") from erreur
        if module_ee is None:
            import ee as module_ee  # importé ici : seul ce client en a besoin

        self._ee = module_ee
        identifiants = module_ee.ServiceAccountCredentials(cle["client_email"], key_data=cle_json)
        module_ee.Initialize(identifiants, project=projet or cle.get("project_id"))

    def __enter__(self) -> ClientEarthEngine:
        return self

    def __exit__(self, *_: object) -> None:
        pass

    def statistiques(
        self, famille: Mapping[str, Any], zone: Sequence[float], debut: date, fin: date
    ) -> list[Document]:
        """Moyenne de la bande sur la zone [Nord, Ouest, Sud, Est], pour chaque image entre debut et fin."""
        if len(zone) != 4:
            raise ValueError("La zone doit être [Nord, Ouest, Sud, Est].")
        ee = self._ee
        nord, ouest, sud, est = zone
        geometrie = ee.Geometry.Rectangle([ouest, sud, est, nord])
        bande, echelle = famille["bande"], famille.get("echelle", 1000)

        def moyenne(image: Any) -> Any:
            valeur = image.reduceRegion(
                reducer=ee.Reducer.mean(), geometry=geometrie, scale=echelle, maxPixels=1e10
            ).get(bande)
            return ee.Feature(None, {"date": image.date().format("YYYY-MM-dd"), "image": image.id(), "valeur": valeur})

        collection = (
            ee.ImageCollection(famille["collection"])
            .filterDate(debut.isoformat(), fin.isoformat())
            .filterBounds(geometrie)
            .select(bande)
        )
        resultat = ee.FeatureCollection(collection.map(moyenne)).getInfo()
        lignes = [
            {
                **element["properties"],
                "collection": famille["collection"],
                "bande": bande,
                "facteur": famille.get("facteur"),
                "zone": list(zone),
            }
            for element in resultat.get("features", [])
        ]
        logger.info("Earth Engine %s/%s %s -> %s : %d images", famille["collection"], bande, debut, fin, len(lignes))
        return lignes
