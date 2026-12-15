"""Injecte des données RH FICTIVES dans un Frappe HR de test, via l'API REST.

Crée des départements, postes, sites, employés et leurs présences des 30 derniers jours.

Prérequis : l'assistant de configuration terminé dans l'interface (http://localhost:8087,
première connexion) : il crée la SOCIÉTÉ, la devise et les listes de base (genres...).
Exemple : société « Ministère de la Santé (test) », pays Togo, devise XOF.

Lancement : python3 injecter_rh.py
"""
import random
from datetime import date, timedelta

import requests

SERVEUR = "http://localhost:8087"
API = f"{SERVEUR}/api/resource"
UTILISATEUR, MOT_DE_PASSE = "Administrator", "admin"   # Frappe local de test uniquement

DEPARTEMENTS = ["Laboratoire", "Pharmacie", "Maternité", "Pédiatrie", "Administration"]
POSTES = ["Infirmier", "Sage-femme", "Médecin", "Technicien de laboratoire", "Pharmacien", "Comptable"]
SITES = ["CHU Sylvanus Olympio", "CHR Sokodé", "CHR Kara", "CMS Bè"]
PRENOMS = ["Kossi", "Ama", "Yao", "Akossiwa", "Komlan", "Abla", "Kodjo", "Afi", "Mawuli", "Essi"]
NOMS = ["Test-Agbeko", "Test-Mensah", "Test-Amegbo", "Test-Kpodar", "Test-Adjovi"]
NB_EMPLOYES = 25
JOURS_DE_PRESENCE = 30

session = requests.Session()
session.headers.update({"Accept": "application/json"})


def verifier(reponse):
    if not reponse.ok:
        raise RuntimeError(f"{reponse.status_code} sur {reponse.url} : {reponse.text[:400]}")
    return reponse.json()


def connecter():
    """Session par cookie (identifiant et mot de passe) : plus simple qu'une clé d'API pour un script local."""
    verifier(session.post(f"{SERVEUR}/api/method/login", json={"usr": UTILISATEUR, "pwd": MOT_DE_PASSE}, timeout=60))


def lister(doctype, champs='["name"]'):
    return verifier(session.get(f"{API}/{doctype}", params={"fields": champs, "limit_page_length": 0}, timeout=60))["data"]


def creer(doctype, document):
    """Crée un document et renvoie son nom (identifiant Frappe)."""
    return verifier(session.post(f"{API}/{doctype}", json=document, timeout=60))["data"]["name"]


def creer_si_absent(doctype, champ, valeur, **autres):
    existants = {d[champ]: d["name"] for d in lister(doctype, f'["name", "{champ}"]')}
    return existants.get(valeur) or creer(doctype, {champ: valeur, **autres})


def main():
    connecter()
    societes = lister("Company")
    if not societes:
        raise SystemExit("Aucune société : termine d'abord l'assistant de configuration dans l'interface.")
    societe = societes[0]["name"]
    genres = [g["name"] for g in lister("Gender")] or ["Male", "Female"]

    departements = [creer_si_absent("Department", "department_name", d, company=societe) for d in DEPARTEMENTS]
    postes = [creer_si_absent("Designation", "designation_name", p) for p in POSTES]
    sites = [creer_si_absent("Branch", "branch", s) for s in SITES]

    aujourd_hui = date.today()
    for i in range(NB_EMPLOYES):
        employe = creer("Employee", {
            "first_name": random.choice(PRENOMS),
            "last_name": random.choice(NOMS),
            "gender": random.choice(genres),
            "date_of_birth": str(aujourd_hui - timedelta(days=random.randint(22 * 365, 60 * 365))),
            "date_of_joining": str(aujourd_hui - timedelta(days=random.randint(60, 3000))),
            "company": societe,
            "department": random.choice(departements),
            "designation": random.choice(postes),
            "branch": random.choice(sites),
            "status": "Active",
        })
        # Présences des derniers jours ouvrés, validées (docstatus 1 = document soumis)
        for decalage in range(1, JOURS_DE_PRESENCE + 1):
            jour = aujourd_hui - timedelta(days=decalage)
            if jour.weekday() >= 5:
                continue
            creer("Attendance", {
                "employee": employe,
                "attendance_date": str(jour),
                "status": random.choices(["Present", "Absent"], weights=[92, 8])[0],
                "company": societe,
                "docstatus": 1,
            })
        print(f"{i + 1}/{NB_EMPLOYES} : employé {employe} et ses présences créés")


if __name__ == "__main__":
    main()
