#!/usr/bin/env python3
"""Teste l'accès à CHIRPS v3 avec le client du pipeline : liste les jours publiés et télécharge le dernier.

CHIRPS est public : pas de compte ni de serveur à installer. Le fichier mondial fait ~15 Mo.
Lancement (depuis ce dossier) : python3 tester_chirps.py      Prérequis : pip install requests
"""
import sys
from datetime import date
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/chirps.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from sources.chirps import ClientChirps  # noqa: E402


def main():
    with ClientChirps() as chirps:
        jours = chirps.jours_publies(date.today().year) or chirps.jours_publies(date.today().year - 1)
        print(f"{len(jours)} jours publiés, du {jours[0]} au {jours[-1]}")
        destination = Path(__file__).resolve().parent / f"essai_chirps_{jours[-1]}.tif"
        chirps.telecharger_jour(jours[-1], destination)
        print(f"OK : {destination} ({destination.stat().st_size} octets)")
    print("Pour activer la source dans Airflow : créer la connexion « chirps » (type HTTP, champs vides).")


if __name__ == "__main__":
    main()
