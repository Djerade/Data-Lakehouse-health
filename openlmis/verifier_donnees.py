"""Vérifie les données d'un OpenLMIS de test, avec le client du pipeline.

Les données de démonstration sont chargées par OpenLMIS au démarrage (profil demo-data) :
il n'y a rien à injecter. Ce script se connecte et compte les éléments de chaque famille.

Lancement (depuis ce dossier) : python3 verifier_donnees.py http://<IP>:8089
"""
import sys
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/openlmis.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from sources.openlmis import FAMILLES, ClientOpenLmis  # noqa: E402

UTILISATEUR, MOT_DE_PASSE = "administrator", "password"   # compte de démonstration


def main():
    if len(sys.argv) != 2:
        raise SystemExit("Usage : python3 verifier_donnees.py http://<IP>:8089")
    with ClientOpenLmis(sys.argv[1], UTILISATEUR, MOT_DE_PASSE) as lmis:
        for famille in FAMILLES:
            print(f"{famille} : {len(lmis.extraire(famille))}")


if __name__ == "__main__":
    main()
