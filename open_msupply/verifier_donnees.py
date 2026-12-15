"""Vérifie les données d'un Open mSupply de test, avec le client du pipeline.

Les données de démonstration (jeu e2e) sont chargées par docker-compose.yaml : il n'y a rien
à injecter. Ce script se connecte et compte les éléments de chaque famille, magasin par
magasin : si les nombres sont > 0, le DAG trouvera des données.

Lancement (depuis ce dossier) : python3 verifier_donnees.py
"""
import sys
from datetime import date
from pathlib import Path

# Réutilise le client du pipeline : serveurAirflow/sources/open_msupply.py
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from commun.http import ErreurApi  # noqa: E402
from sources.open_msupply import FAMILLES_PAR_MAGASIN, ClientOpenMsupply  # noqa: E402

SERVEUR = "http://localhost:8086"
UTILISATEUR, MOT_DE_PASSE = "Admin", "pass"   # compte du jeu de démonstration
DEPUIS = date(2000, 1, 1)                     # tout l'historique pour mouvements et réquisitions


def main():
    with ClientOpenMsupply(SERVEUR, UTILISATEUR, MOT_DE_PASSE) as oms:
        print(f"{len(oms.extraire('magasins'))} magasins sur le site")
        for magasin in oms.magasins_accessibles():
            try:
                comptes = {
                    famille: len(oms.extraire(famille, store_id=magasin["id"], depuis=DEPUIS))
                    for famille in sorted(FAMILLES_PAR_MAGASIN)
                }
            except ErreurApi as erreur:
                if erreur.statut != 403:
                    raise
                comptes = "accès refusé"
            print(f"- {magasin['name']} ({magasin['code']}) : {comptes}")


if __name__ == "__main__":
    main()
