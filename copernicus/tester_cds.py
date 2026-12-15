"""Teste l'accès au Copernicus Climate Data Store (CDS) avec le client du pipeline.

Copernicus est un service en ligne : pas de serveur à installer ni de données à injecter.
Ce script télécharge UNE heure de température ERA5-Land sur le Togo (petit fichier) pour
vérifier le jeton et l'acceptation de la licence.

Prérequis :
  1. Compte sur https://cds.climate.copernicus.eu, jeton copié depuis la page « Your profile ».
  2. Licence d'ERA5-Land acceptée : page du jeu de données > Download > bas du formulaire.
  3. pip install "cdsapi>=0.7.7"

Lancement (depuis ce dossier) :
  CDS_JETON=<ton jeton> python3 tester_cds.py
Le jeton est lu dans une variable d'environnement pour ne pas l'écrire dans un fichier.
"""
import os
import sys
from datetime import date, timedelta
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/copernicus.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from sources.copernicus import DELAI_PUBLICATION_JOURS, URL_CDS, ZONE_TOGO  # noqa: E402

DESTINATION = Path(__file__).resolve().parent / "essai_era5_land.nc"


def main():
    jeton = os.environ.get("CDS_JETON")
    if not jeton:
        raise SystemExit("Définis d'abord le jeton : CDS_JETON=<jeton> python3 tester_cds.py")

    import cdsapi

    jour = date.today() - timedelta(days=DELAI_PUBLICATION_JOURS)
    client = cdsapi.Client(url=URL_CDS, key=jeton)
    requete = {
        "variable": ["2m_temperature"],
        "year": f"{jour.year}", "month": f"{jour.month:02d}", "day": f"{jour.day:02d}",
        "time": ["12:00"],
        "area": list(ZONE_TOGO),
        "data_format": "netcdf",
        "download_format": "unarchived",
    }
    # Même requête que le pipeline (sources/copernicus.py), limitée à une heure pour un essai rapide
    print(f"Requête ERA5-Land du {jour} (file d'attente du CDS : quelques minutes)...")
    client.retrieve("reanalysis-era5-land", requete, str(DESTINATION))
    print(f"OK : {DESTINATION} ({DESTINATION.stat().st_size} octets)")
    print("Le pipeline utilisera le même jeton dans la connexion Airflow « copernicus ».")


if __name__ == "__main__":
    main()
