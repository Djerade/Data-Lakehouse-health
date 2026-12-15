#!/usr/bin/env python3
"""Teste l'accès à Google Earth Engine avec le client du pipeline : NDVI moyen du Togo sur 2 mois.

Prérequis :
  1. Projet Google Cloud enregistré pour Earth Engine (https://code.earthengine.google.com/register).
  2. Compte de service dans ce projet, avec le rôle « Earth Engine Resource Viewer », et sa clé JSON.
  3. pip install earthengine-api requests

Lancement (depuis ce dossier) :
  GEE_CLE=/chemin/vers/cle.json python3 tester_gee.py
La clé est lue dans un fichier indiqué par une variable d'environnement, pour ne pas l'écrire dans le code.
"""
import os
import sys
from datetime import date, timedelta
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/earth_engine.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from sources.copernicus import ZONE_TOGO  # noqa: E402
from sources.earth_engine import FAMILLES_DEFAUT, ClientEarthEngine  # noqa: E402


def main():
    chemin = os.environ.get("GEE_CLE")
    if not chemin:
        raise SystemExit("Indique d'abord la clé : GEE_CLE=/chemin/vers/cle.json python3 tester_gee.py")
    fin = date.today()
    with ClientEarthEngine(Path(chemin).read_text()) as gee:
        lignes = gee.statistiques(FAMILLES_DEFAUT["ndvi"], ZONE_TOGO, fin - timedelta(days=60), fin)
    for ligne in lignes:
        valeur = ligne["valeur"] * ligne["facteur"] if ligne["valeur"] is not None else None
        print(f"{ligne['date']} : NDVI moyen {valeur}")
    print(f"OK : {len(lignes)} images. Dans Airflow : connexion « earth_engine », Password = contenu de la clé JSON.")


if __name__ == "__main__":
    main()
