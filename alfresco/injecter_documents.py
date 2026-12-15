"""Injecte des documents FICTIFS dans un Alfresco de test, via l'API REST v1.

Crée le site « sante » puis, dans sa bibliothèque de documents, des rapports
(texte et CSV) rangés par type et par mois : Rapports/<type>/<AAAA-MM>/...

Prérequis : Alfresco démarré (docker compose up -d) et prêt.
Lancement : python3 injecter_documents.py
"""
import random
from datetime import date, timedelta

import requests

SERVEUR = "http://localhost:8088"
API = f"{SERVEUR}/alfresco/api/-default-/public/alfresco/versions/1"
AUTH = ("admin", "admin")          # Alfresco local de test uniquement

SITE = "sante"
TYPES_RAPPORT = ["paludisme", "vaccination", "nutrition", "laboratoire"]
DISTRICTS = ["Golfe", "Lomé-Commune", "Tchaoudjo", "Kozah", "Tône"]
NB_DOCUMENTS = 40

session = requests.Session()
session.auth = AUTH
session.headers.update({"Accept": "application/json"})


def verifier(reponse, ignorer=()):
    if reponse.status_code in ignorer:
        return None
    if not reponse.ok:
        raise RuntimeError(f"{reponse.status_code} sur {reponse.url} : {reponse.text[:300]}")
    return reponse.json()


def creer_site():
    """Crée le site (ignoré s'il existe déjà : 409)."""
    verifier(
        session.post(f"{API}/sites", json={"id": SITE, "title": "Santé (test)", "visibility": "PUBLIC"}, timeout=120),
        ignorer=(409,),
    )
    conteneur = verifier(session.get(f"{API}/sites/{SITE}/containers/documentLibrary", timeout=60))
    return conteneur["entry"]["id"]


def contenu_rapport(type_rapport, district, jour):
    lignes = ["semaine;district;cas;deces"]
    for semaine in range(1, 5):
        lignes.append(f"{semaine};{district};{random.randint(0, 300)};{random.randint(0, 5)}")
    entete = f"Rapport {type_rapport} - district {district} - {jour:%B %Y} (données fictives)\n"
    return entete, "\n".join(lignes) + "\n"


def deposer(id_bibliotheque, chemin, nom, contenu, type_mime):
    """Dépose un fichier ; les dossiers du chemin sont créés au besoin (relativePath)."""
    return verifier(session.post(
        f"{API}/nodes/{id_bibliotheque}/children",
        files={"filedata": (nom, contenu.encode("utf-8"), type_mime)},
        data={"name": nom, "relativePath": chemin, "nodeType": "cm:content", "autoRename": "true"},
        timeout=120,
    ))["entry"]


def main():
    id_bibliotheque = creer_site()
    for i in range(NB_DOCUMENTS):
        type_rapport, district = random.choice(TYPES_RAPPORT), random.choice(DISTRICTS)
        jour = date.today() - timedelta(days=random.randint(0, 365))
        chemin = f"Rapports/{type_rapport}/{jour:%Y-%m}"
        entete, csv = contenu_rapport(type_rapport, district, jour)
        if i % 2:
            noeud = deposer(id_bibliotheque, chemin, f"{type_rapport}_{district}.csv", csv, "text/csv")
        else:
            noeud = deposer(id_bibliotheque, chemin, f"{type_rapport}_{district}.txt", entete + csv, "text/plain")
        print(f"{i + 1}/{NB_DOCUMENTS} : {chemin}/{noeud['name']}")


if __name__ == "__main__":
    main()
