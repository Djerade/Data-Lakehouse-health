#!/usr/bin/env python3
"""Injecte des données de TEST dans Frappe / ERPNext (API REST), pour tester les extractions Airflow.

Ce qui est créé :
- sites (Branch)       : villes du Togo (Lomé, Kara, Sokodé...), une seule fois
- employés (Employee)  : N employés répartis dans les départements, postes et sites existants

Les départements (Department) et postes (Designation) créés par défaut par ERPNext sont réutilisés.
Les présences (Attendance) et congés (Leave Application) demandent l'application Frappe HR (hrms),
absente de l'image frappe/erpnext : ils ne sont pas créés.

Authentification : la clé et le secret d'API (Users > Administrator > Settings > API Access),
les mêmes que la connexion Airflow « frappe ». Aucune dépendance : bibliothèque standard uniquement.

Usage :
    FRAPPE_CLE=<api key> FRAPPE_SECRET=<api secret> python3 injecter_frappe.py
    FRAPPE_CLE=... FRAPPE_SECRET=... python3 injecter_frappe.py --employes 50 --graine 42
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, timedelta

SITES = ["Lomé", "Kara", "Sokodé", "Atakpamé", "Kpalimé", "Dapaong", "Tsévié", "Aného"]
PRENOMS_F = ["Akossiwa", "Ama", "Afi", "Kafui", "Yawa", "Essi", "Abla", "Mawuena", "Sena", "Dzifa", "Adjo", "Enyonam"]
PRENOMS_H = ["Kossi", "Koffi", "Komlan", "Yao", "Kodjo", "Kwami", "Edem", "Sélom", "Mawuli", "Kokou", "Elom", "Délali"]
NOMS = ["Agbeko", "Amouzou", "Mensah", "Lawson", "Adjovi", "Kpodar", "Tchala", "Gnassingbé", "Dossou",
        "Akakpo", "Atsu", "Bodjona", "Koudjo", "Ayivi", "Sossou", "Tagba", "Wilson", "Kuevi"]


class Frappe:
    def __init__(self, url: str, cle: str, secret: str) -> None:
        self.url = url.rstrip("/")
        self.entetes = {"Authorization": f"token {cle}:{secret}", "Accept": "application/json",
                        "Content-Type": "application/json"}

    def _appel(self, methode: str, chemin: str, corps: dict | None = None, params: dict | None = None) -> dict:
        url = f"{self.url}{chemin}"
        if params:
            url += "?" + urllib.parse.urlencode(params)
        donnees = json.dumps(corps).encode() if corps is not None else None
        requete = urllib.request.Request(url, donnees, self.entetes, method=methode)
        try:
            with urllib.request.urlopen(requete, timeout=60) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            sys.exit(f"{methode} {chemin} -> {e.code} : {e.read().decode()[:500]}")

    def liste(self, doctype: str, champs: list[str], filtres: list | None = None) -> list[dict]:
        params = {"fields": json.dumps(champs), "limit_page_length": 0}
        if filtres:
            params["filters"] = json.dumps(filtres)
        return self._appel("GET", f"/api/resource/{urllib.parse.quote(doctype)}", params=params)["data"]

    def creer(self, doctype: str, document: dict) -> dict:
        return self._appel("POST", f"/api/resource/{urllib.parse.quote(doctype)}", document)["data"]


def date_aleatoire(hasard: random.Random, debut: date, fin: date) -> date:
    return debut + timedelta(days=hasard.randint(0, (fin - debut).days))


def sans_accents(texte: str) -> str:
    """« Gnassingbé » -> « gnassingbe » : Frappe refuse les accents dans les e-mails."""
    return unicodedata.normalize("NFKD", texte).encode("ascii", "ignore").decode().lower()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", default="http://localhost:8087")
    p.add_argument("--employes", type=int, default=30)
    p.add_argument("--graine", type=int, default=None, help="graine aléatoire (reproductible)")
    a = p.parse_args()
    cle, secret = os.environ.get("FRAPPE_CLE"), os.environ.get("FRAPPE_SECRET")
    if not cle or not secret:
        sys.exit("Définir FRAPPE_CLE et FRAPPE_SECRET (clé et secret d'API de l'utilisateur).")
    hasard = random.Random(a.graine)
    frappe = Frappe(a.url, cle, secret)

    societes = frappe.liste("Company", ["name"])
    if not societes:
        sys.exit("Aucune société : terminer d'abord l'assistant de configuration d'ERPNext.")
    societe = societes[0]["name"]

    # ---------- Sites (Branch) ----------
    existants = {b["name"] for b in frappe.liste("Branch", ["name"])}
    for site in SITES:
        if site not in existants:
            frappe.creer("Branch", {"branch": site})
    print(f"Sites : {len(SITES)} ({len(set(SITES) - existants)} créés)")

    departements = [d["name"] for d in frappe.liste("Department", ["name"], [["company", "=", societe], ["is_group", "=", 0]])]
    postes = [d["name"] for d in frappe.liste("Designation", ["name"])]
    if not departements or not postes:
        sys.exit(f"Il manque des départements ({len(departements)}) ou des postes ({len(postes)}).")
    print(f"Société {societe} : {len(departements)} départements, {len(postes)} postes")

    # ---------- Employés ----------
    aujourd_hui = date.today()
    for n in range(a.employes):
        femme = hasard.random() < 0.5
        prenom = hasard.choice(PRENOMS_F if femme else PRENOMS_H)
        nom = hasard.choice(NOMS)
        embauche = date_aleatoire(hasard, aujourd_hui - timedelta(days=15 * 365), aujourd_hui - timedelta(days=30))
        employe = {
            "first_name": prenom,
            "last_name": nom,
            "gender": "Female" if femme else "Male",
            "date_of_birth": date_aleatoire(hasard, date(1965, 1, 1), date(2002, 12, 31)).isoformat(),
            "date_of_joining": embauche.isoformat(),
            "company": societe,
            "department": hasard.choice(departements),
            "designation": hasard.choice(postes),
            "branch": hasard.choice(SITES),
            "cell_number": f"+228 9{hasard.randint(0, 9)} {hasard.randint(10, 99)} {hasard.randint(10, 99)} {hasard.randint(10, 99)}",
            "personal_email": f"{sans_accents(prenom)}.{sans_accents(nom)}{hasard.randint(1, 99)}@exemple.tg",
            "status": "Active",
        }
        # Environ 1 sur 10 a quitté l'entreprise (statut et date de départ)
        if hasard.random() < 0.1:
            employe["status"] = "Left"
            employe["relieving_date"] = date_aleatoire(hasard, embauche + timedelta(days=1), aujourd_hui).isoformat()
        cree = frappe.creer("Employee", employe)
        print(f"  employé {n + 1}/{a.employes} : {cree['name']} {prenom} {nom} ({employe['status']})")

    print("Terminé.")


if __name__ == "__main__":
    main()
