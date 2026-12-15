#!/usr/bin/env python3
"""Injecte des données de TEST dans Open mSupply (API GraphQL), pour tester les extractions Airflow.

Ce qui est créé dans le magasin choisi (GRY par défaut) :
- réceptions (inbound shipments) VÉRIFIÉES          -> créent du STOCK (famille « stock »)
- une réception laissée au statut DELIVERED          -> variété de statuts (famille « mouvements »)
- expéditions (outbound shipments) ALLOCATED/PICKED/SHIPPED, prises sur ce stock (famille « mouvements »)
- réquisitions de commande (request requisitions) en brouillon ou envoyées (famille « requisitions »)

Toutes les données portent la marque « TEST-AIRFLOW » (lots, commentaires, références) pour les
retrouver facilement. Aucune dépendance : bibliothèque standard Python uniquement.

Usage :
    python3 injecter_open_msupply.py                         # GRY, 5 réceptions, 4 expéditions, 3 réquisitions
    python3 injecter_open_msupply.py --magasin FEAT --receptions 10 --expeditions 8 --requisitions 5
    python3 injecter_open_msupply.py --graine 42             # tirage reproductible
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import urllib.request
import uuid
from datetime import date, timedelta

MARQUE = "TEST-AIRFLOW"


class OpenMsupply:
    def __init__(self, url: str, utilisateur: str, mot_de_passe: str) -> None:
        self.url = f"{url.rstrip('/')}/graphql"
        self.jeton = None
        reponse = self.requete(
            "query($u:String!,$p:String!){ authToken(username:$u,password:$p){"
            " ... on AuthToken { token } ... on AuthTokenError { error { description } } } }",
            {"u": utilisateur, "p": mot_de_passe},
        )["authToken"]
        if "token" not in reponse:
            sys.exit(f"Connexion refusée : {reponse}")
        self.jeton = reponse["token"]

    def requete(self, texte: str, variables: dict | None = None) -> dict:
        entetes = {"Content-Type": "application/json"}
        if self.jeton:
            entetes["Authorization"] = f"Bearer {self.jeton}"
        corps = json.dumps({"query": texte, "variables": variables or {}}).encode()
        with urllib.request.urlopen(urllib.request.Request(self.url, corps, entetes), timeout=60) as r:
            donnees = json.load(r)
        if donnees.get("errors"):
            raise RuntimeError(json.dumps(donnees["errors"], ensure_ascii=False))
        return donnees["data"]

    def muter(self, nom: str, magasin: str, entree: dict) -> dict:
        """Lance une mutation ; échoue avec le message d'Open mSupply si elle renvoie une erreur."""
        type_ = nom[0].upper() + nom[1:]
        texte = (
            f"mutation($s:String!,$i:{type_}Input!){{ r: {nom}(storeId:$s,input:$i){{"
            f" __typename ... on {type_}Error {{ error {{ description }} }} }} }}"
        )
        resultat = self.requete(texte, {"s": magasin, "i": entree})["r"]
        if not resultat["__typename"].endswith("Node"):
            raise RuntimeError(f"{nom} : {resultat}")
        return resultat

    def liste(self, champ: str, connecteur: str, magasin: str, filtre: dict, champs: str) -> list[dict]:
        texte = (
            f"query($s:String!,$f:{champ[0].upper()}{champ[1:-1]}FilterInput){{ r: {champ}(storeId:$s,filter:$f,"
            f" page:{{first:1000}}){{ ... on {connecteur} {{ nodes {{ {champs} }} }} }} }}"
        )
        return self.requete(texte, {"s": magasin, "f": filtre})["r"]["nodes"]


def nouvel_id() -> str:
    return str(uuid.uuid4())


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8086")
    p.add_argument("--utilisateur", default="Admin")
    p.add_argument("--mot-de-passe", default="pass")
    p.add_argument("--magasin", default="GRY", help="code du magasin (GRY, FEAT, SLY...)")
    p.add_argument("--receptions", type=int, default=5)
    p.add_argument("--expeditions", type=int, default=4)
    p.add_argument("--requisitions", type=int, default=3)
    p.add_argument("--graine", type=int, default=None, help="graine aléatoire (reproductible)")
    a = p.parse_args()
    hasard = random.Random(a.graine)

    oms = OpenMsupply(a.url, a.utilisateur, a.mot_de_passe)
    moi = oms.requete("{ me { ... on UserNode { stores { nodes { id code name nameId } } } } }")["me"]
    magasins = {m["code"]: m for m in moi["stores"]["nodes"]}
    if a.magasin not in magasins:
        sys.exit(f"Magasin {a.magasin!r} inaccessible. Disponibles : {sorted(magasins)}")
    magasin = magasins[a.magasin]
    sid = magasin["id"]
    print(f"Magasin : {magasin['code']} - {magasin['name']} ({sid})")

    articles = oms.liste(
        "items", "ItemConnector", sid, {"isVisible": True, "type": {"equalTo": "STOCK"}}, "id code name defaultPackSize"
    )
    noms = "id code name store { id }"
    fournisseurs = [n for n in oms.liste("names", "NameConnector", sid, {"isSupplier": True}, noms) if n["id"] != magasin["nameId"]]
    clients = [n for n in oms.liste("names", "NameConnector", sid, {"isCustomer": True}, noms) if n["id"] != magasin["nameId"]]
    # Une réquisition de commande s'adresse à un autre MAGASIN fournisseur
    magasins_fournisseurs = [n for n in fournisseurs if n["store"]]
    if not articles or not fournisseurs or not clients:
        sys.exit(f"Données de base insuffisantes : {len(articles)} articles, {len(fournisseurs)} fournisseurs, {len(clients)} clients")
    print(f"{len(articles)} articles, {len(fournisseurs)} fournisseurs, {len(clients)} clients")

    # ---------- Réceptions -> stock ----------
    for n in range(a.receptions):
        fournisseur = hasard.choice(fournisseurs)
        facture = nouvel_id()
        oms.muter("insertInboundShipment", sid, {
            "id": facture, "otherPartyId": fournisseur["id"],
            "theirReference": f"{MARQUE}-BL-{hasard.randint(1000, 9999)}", "comment": f"{MARQUE} réception {n + 1}",
        })
        for article in hasard.sample(articles, k=min(len(articles), hasard.randint(3, 6))):
            cout = round(hasard.uniform(0.5, 80), 2)
            oms.muter("insertInboundShipmentLine", sid, {
                "id": nouvel_id(), "invoiceId": facture, "itemId": article["id"],
                "packSize": float(article["defaultPackSize"] or 1),
                "numberOfPacks": float(hasard.randint(20, 300)),
                "batch": f"{MARQUE}-{hasard.randint(10000, 99999)}",
                "expiryDate": (date.today() + timedelta(days=hasard.randint(60, 900))).isoformat(),
                "manufactureDate": (date.today() - timedelta(days=hasard.randint(30, 400))).isoformat(),
                "costPricePerPack": cout, "sellPricePerPack": round(cout * 1.25, 2),
            })
        # La dernière réception reste « livrée » (pas de stock) pour varier les statuts
        statut = "DELIVERED" if n == a.receptions - 1 and a.receptions > 1 else "VERIFIED"
        oms.muter("updateInboundShipment", sid, {"id": facture, "status": statut})
        print(f"  réception {n + 1}/{a.receptions} de {fournisseur['name']} : {statut}")

    # ---------- Expéditions, prises sur le stock disponible ----------
    stock = [
        s for s in oms.liste("stockLines", "StockLineConnector", sid, {"hasPacksInStore": True},
                             "id itemId availableNumberOfPacks")
        if s["availableNumberOfPacks"] >= 2
    ]
    statuts = ["ALLOCATED", "PICKED", "SHIPPED"]
    for n in range(a.expeditions):
        if not stock:
            print("  plus de stock disponible : expéditions arrêtées")
            break
        client = hasard.choice(clients)
        facture = nouvel_id()
        oms.muter("insertOutboundShipment", sid, {
            "id": facture, "otherPartyId": client["id"], "comment": f"{MARQUE} expédition {n + 1}",
            "theirReference": f"{MARQUE}-CMD-{hasard.randint(1000, 9999)}",
        })
        for ligne in hasard.sample(stock, k=min(len(stock), hasard.randint(2, 4))):
            quantite = max(1, int(ligne["availableNumberOfPacks"] * hasard.uniform(0.05, 0.3)))
            oms.muter("insertOutboundShipmentLine", sid, {
                "id": nouvel_id(), "invoiceId": facture, "stockLineId": ligne["id"], "numberOfPacks": float(quantite),
            })
            ligne["availableNumberOfPacks"] -= quantite
        stock = [s for s in stock if s["availableNumberOfPacks"] >= 2]
        statut = statuts[n % len(statuts)]
        oms.muter("updateOutboundShipment", sid, {"id": facture, "status": statut})
        print(f"  expédition {n + 1}/{a.expeditions} vers {client['name']} : {statut}")

    # ---------- Réquisitions de commande ----------
    if a.requisitions and not magasins_fournisseurs:
        print("  aucun magasin fournisseur : réquisitions ignorées")
    for n in range(a.requisitions if magasins_fournisseurs else 0):
        fournisseur = hasard.choice(magasins_fournisseurs)
        requisition = nouvel_id()
        oms.muter("insertRequestRequisition", sid, {
            "id": requisition, "otherPartyId": fournisseur["id"], "minMonthsOfStock": 1.0, "maxMonthsOfStock": 3.0,
            "comment": f"{MARQUE} réquisition {n + 1}", "theirReference": f"{MARQUE}-REQ-{hasard.randint(1000, 9999)}",
        })
        for article in hasard.sample(articles, k=min(len(articles), hasard.randint(3, 8))):
            ligne = nouvel_id()
            oms.muter("insertRequestRequisitionLine", sid, {"id": ligne, "itemId": article["id"], "requisitionId": requisition})
            oms.muter("updateRequestRequisitionLine", sid, {"id": ligne, "requestedQuantity": float(hasard.randint(10, 500))})
        # Une sur deux est envoyée, les autres restent en brouillon
        if n % 2 == 0:
            oms.muter("updateRequestRequisition", sid, {"id": requisition, "status": "SENT"})
        print(f"  réquisition {n + 1}/{a.requisitions} vers {fournisseur['name']} : {'SENT' if n % 2 == 0 else 'DRAFT'}")

    print("Terminé.")


if __name__ == "__main__":
    main()
