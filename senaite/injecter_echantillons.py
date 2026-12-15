"""Injecte des échantillons FICTIFS dans un SENAITE de test, via l'API JSON.

Prérequis : client, contact, type d'échantillon et services créés dans l'interface.
Lancement : python3 injecter_echantillons.py
"""
import random
from datetime import datetime, timedelta

import requests

API = "http://localhost:8085/senaite/@@API/senaite/v1"
AUTH = ("admin", "admin")          # SENAITE local de test uniquement

NOM_CLIENT = "CHU Test"
NOM_TYPE_ECHANTILLON = "Sang"
MOTS_CLES_SERVICES = ["HB", "GLY"]  # mots-clés des services d'analyse
NB_ECHANTILLONS = 20

session = requests.Session()
session.auth = AUTH
session.headers.update({"Accept": "application/json"})


def lister(portal_type):
    """Tous les objets d'un type (on suit la pagination « next »)."""
    url, params, items = f"{API}/{portal_type}", {"limit": 100, "complete": "yes"}, []
    while url:
        reponse = session.get(url, params=params, timeout=60)
        reponse.raise_for_status()
        donnees = reponse.json()
        items += donnees.get("items", [])
        url, params = donnees.get("next"), None
    return items


def uid_par(portal_type, champ, valeur):
    for item in lister(portal_type):
        if item.get(champ) == valeur:
            return item["uid"]
    raise LookupError(f"{portal_type} avec {champ}={valeur!r} introuvable : crée-le dans l'interface.")


def poster(chemin, corps):
    reponse = session.post(f"{API}/{chemin}", json=corps, timeout=120)
    if not reponse.ok:
        raise RuntimeError(f"{reponse.status_code} sur {chemin} : {reponse.text[:300]}")
    return reponse.json().get("items", [])


def main():
    client = uid_par("Client", "title", NOM_CLIENT)
    contact = lister("Contact")[0]["uid"]       # premier contact (celui de CHU Test)
    type_echantillon = uid_par("SampleType", "title", NOM_TYPE_ECHANTILLON)
    services = [uid_par("AnalysisService", "getKeyword", k) for k in MOTS_CLES_SERVICES]

    for i in range(NB_ECHANTILLONS):
        preleve_le = datetime.now() - timedelta(days=random.randint(0, 60), hours=random.randint(0, 23))
        # 1. Création de l'échantillon (AnalysisRequest) dans le client
        cree = poster(f"AnalysisRequest/create/{client}", {
            "Contact": contact,
            "SampleType": type_echantillon,
            "DateSampled": preleve_le.strftime("%Y-%m-%d %H:%M:%S"),
            "Analyses": services,
        })
        uid = cree[0]["uid"]
        # 2. Réception au laboratoire (transition de workflow)
        poster("update", {"uid": uid, "transition": "receive"})
        print(f"{i + 1}/{NB_ECHANTILLONS} : {cree[0].get('id')} créé et reçu")


if __name__ == "__main__":
    main()
