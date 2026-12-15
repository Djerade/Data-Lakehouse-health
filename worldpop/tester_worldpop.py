#!/usr/bin/env python3
"""Teste l'accès à WorldPop avec le client du pipeline : années disponibles et téléchargement d'une année.

WorldPop est public : pas de compte ni de serveur à installer. Le Togo à 100 m fait quelques Mo.
Lancement (depuis ce dossier) : python3 tester_worldpop.py [TGO] [2026]      Prérequis : pip install requests
"""
import sys
from datetime import date
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/worldpop.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from sources.worldpop import JEU_DEFAUT, ClientWorldPop  # noqa: E402


def main():
    pays = sys.argv[1] if len(sys.argv) > 1 else "TGO"
    annee = int(sys.argv[2]) if len(sys.argv) > 2 else date.today().year
    with ClientWorldPop() as worldpop:
        fichiers = worldpop.fichiers(pays, JEU_DEFAUT)
        print(f"{JEU_DEFAUT} {pays} : années {min(fichiers)} à {max(fichiers)}")
        destination = Path(__file__).resolve().parent / f"essai_worldpop_{pays.lower()}_{annee}.tif"
        worldpop.telecharger(fichiers[annee], destination)
        print(f"OK : {destination} ({destination.stat().st_size} octets)")
    print("Pour activer la source dans Airflow : créer la connexion « worldpop » (type HTTP, champs vides).")


if __name__ == "__main__":
    main()
