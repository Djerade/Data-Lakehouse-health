#!/usr/bin/env python3
"""Injecte des données de TEST dans un serveur FHIR R4 (HAPI), pour tester les extractions Airflow.

Profils :
- ihris    : organisations, établissements (Location), personnel (Practitioner) et postes (PractitionerRole) ;
- openelis : laboratoires, patients, demandes d'analyse (ServiceRequest), échantillons (Specimen),
             résultats (Observation) et comptes rendus (DiagnosticReport).

OpenMRS n'est pas concerné : son image de test crée déjà des patients de démonstration, et son API FHIR
n'accepte pas de patients sans identifiants OpenMRS valides.

Tout est envoyé en Bundles « transaction » (tout ou rien) et porte l'étiquette meta.tag TEST-AIRFLOW.
Aucune dépendance : bibliothèque standard Python uniquement.

Usage :
    python3 injecter_fhir.py --profil ihris    --url http://localhost:8094/fhir
    python3 injecter_fhir.py --profil openelis --url http://localhost:8093/fhir --patients 40 --graine 42
"""
from __future__ import annotations

import argparse
import base64
import json
import random
import sys
import urllib.error
import urllib.request
import uuid
from datetime import date, datetime, timedelta, timezone

MARQUE = {"system": "https://exemple.tg/tags", "code": "TEST-AIRFLOW"}

VILLES = ["Lomé", "Kara", "Sokodé", "Atakpamé", "Kpalimé", "Dapaong", "Tsévié", "Aného"]
PRENOMS_F = ["Akossiwa", "Ama", "Afi", "Kafui", "Yawa", "Essi", "Abla", "Mawuena", "Sena", "Dzifa", "Adjo", "Enyonam"]
PRENOMS_H = ["Kossi", "Koffi", "Komlan", "Yao", "Kodjo", "Kwami", "Edem", "Sélom", "Mawuli", "Kokou", "Elom", "Délali"]
NOMS = ["Agbeko", "Amouzou", "Mensah", "Lawson", "Adjovi", "Kpodar", "Tchala", "Dossou", "Akakpo", "Atsu",
        "Bodjona", "Koudjo", "Ayivi", "Sossou", "Tagba", "Wilson", "Kuevi"]
METIERS = [("Médecin", "309343006"), ("Infirmier", "106292003"), ("Sage-femme", "309453006"),
           ("Technicien de laboratoire", "159282002"), ("Pharmacien", "46255001")]
# Analyses de laboratoire : (code LOINC, libellé, unité, valeur min, valeur max) ; unité None = résultat qualitatif
ANALYSES = [
    ("718-7", "Hémoglobine", "g/dL", 7.0, 16.5),
    ("2345-7", "Glycémie", "mg/dL", 60, 250),
    ("2160-0", "Créatinine", "mg/dL", 0.5, 3.0),
    ("6690-2", "Leucocytes", "10*3/uL", 2.5, 18.0),
    ("70569-9", "Paludisme (TDR)", None, None, None),
    ("75622-1", "VIH 1/2 (test rapide)", None, None, None),
]
ECHANTILLONS = [("119297000", "Sang"), ("122575003", "Urine"), ("119361006", "Plasma")]


class Fhir:
    def __init__(self, url: str, utilisateur: str | None, mot_de_passe: str | None) -> None:
        self.url = url.rstrip("/")
        self.entetes = {"Content-Type": "application/fhir+json", "Accept": "application/fhir+json"}
        if utilisateur and mot_de_passe:
            jeton = base64.b64encode(f"{utilisateur}:{mot_de_passe}".encode()).decode()
            self.entetes["Authorization"] = f"Basic {jeton}"

    def appel(self, methode: str, chemin: str, corps: dict | None = None) -> dict:
        donnees = json.dumps(corps).encode() if corps is not None else None
        requete = urllib.request.Request(f"{self.url}{chemin}", donnees, self.entetes, method=methode)
        try:
            with urllib.request.urlopen(requete, timeout=120) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            sys.exit(f"{methode} {chemin} -> {e.code} : {e.read().decode()[:800]}")
        except urllib.error.URLError as e:
            sys.exit(f"Serveur FHIR injoignable ({self.url}) : {e.reason}")

    def transaction(self, ressources: list[tuple[str, dict]]) -> int:
        """Crée les ressources en une transaction ; ressources = [(urn:uuid, ressource), ...]."""
        bundle = {
            "resourceType": "Bundle",
            "type": "transaction",
            "entry": [
                {"fullUrl": urn, "resource": r, "request": {"method": "POST", "url": r["resourceType"]}}
                for urn, r in ressources
            ],
        }
        reponse = self.appel("POST", "", bundle)
        return len(reponse.get("entry", []))

    def compter(self, ressource: str) -> int:
        return self.appel("GET", f"/{ressource}?_summary=count").get("total", 0)


def urn() -> str:
    return f"urn:uuid:{uuid.uuid4()}"


def marque(ressource: dict) -> dict:
    ressource["meta"] = {"tag": [MARQUE]}
    return ressource


def date_aleatoire(hasard: random.Random, debut: date, fin: date) -> date:
    return debut + timedelta(days=hasard.randint(0, (fin - debut).days))


def personne(hasard: random.Random) -> dict:
    femme = hasard.random() < 0.5
    return {
        "name": [{"family": hasard.choice(NOMS), "given": [hasard.choice(PRENOMS_F if femme else PRENOMS_H)]}],
        "gender": "female" if femme else "male",
        "birthDate": date_aleatoire(hasard, date(1950, 1, 1), date(2020, 12, 31)).isoformat(),
        "telecom": [{"system": "phone", "value": f"+228 9{hasard.randint(0, 9)} {hasard.randint(10, 99)} {hasard.randint(10, 99)} {hasard.randint(10, 99)}"}],
        "address": [{"city": hasard.choice(VILLES), "country": "TG"}],
    }


def profil_ihris(fhir: Fhir, hasard: random.Random, nb: int) -> None:
    ressources: list[tuple[str, dict]] = []
    ministere = urn()
    ressources.append((ministere, marque({"resourceType": "Organization", "name": "Ministère de la Santé (TEST)", "active": True})))
    sites = []
    for ville in VILLES:
        organisation, site = urn(), urn()
        ressources.append((organisation, marque({
            "resourceType": "Organization", "name": f"District sanitaire de {ville}", "active": True,
            "partOf": {"reference": ministere},
        })))
        ressources.append((site, marque({
            "resourceType": "Location", "name": f"Centre hospitalier de {ville}", "status": "active",
            "address": {"city": ville, "country": "TG"}, "managingOrganization": {"reference": organisation},
        })))
        sites.append((organisation, site))
    for _ in range(nb):
        praticien = urn()
        ressources.append((praticien, marque({"resourceType": "Practitioner", "active": True, **personne(hasard)})))
        metier, code = hasard.choice(METIERS)
        organisation, site = hasard.choice(sites)
        debut = date_aleatoire(hasard, date(2005, 1, 1), date.today() - timedelta(days=30))
        ressources.append((urn(), marque({
            "resourceType": "PractitionerRole", "active": hasard.random() > 0.1,
            "practitioner": {"reference": praticien}, "organization": {"reference": organisation},
            "location": [{"reference": site}],
            "code": [{"coding": [{"system": "http://snomed.info/sct", "code": code, "display": metier}], "text": metier}],
            "period": {"start": debut.isoformat()},
        })))
    print(f"Transaction iHRIS : {fhir.transaction(ressources)} ressources créées")
    for ressource in ("Organization", "Location", "Practitioner", "PractitionerRole"):
        print(f"  {ressource} : {fhir.compter(ressource)}")


def profil_openelis(fhir: Fhir, hasard: random.Random, nb: int) -> None:
    ressources: list[tuple[str, dict]] = []
    laboratoires = []
    for ville in VILLES[:4]:
        laboratoire = urn()
        ressources.append((laboratoire, marque({"resourceType": "Organization", "name": f"Laboratoire de {ville}", "active": True})))
        laboratoires.append(laboratoire)
    maintenant = datetime.now(timezone.utc)
    for n in range(nb):
        patient = urn()
        ressources.append((patient, marque({
            "resourceType": "Patient", "active": True,
            "identifier": [{"system": "https://exemple.tg/openelis/patient", "value": f"TEST-{n + 1:05d}"}],
            **personne(hasard),
        })))
        laboratoire = hasard.choice(laboratoires)
        for _ in range(hasard.randint(1, 3)):
            code, libelle, unite, minimum, maximum = hasard.choice(ANALYSES)
            prelevement = maintenant - timedelta(days=hasard.randint(0, 60), hours=hasard.randint(0, 23))
            demande, echantillon, resultat = urn(), urn(), urn()
            code_fhir = {"coding": [{"system": "http://loinc.org", "code": code, "display": libelle}], "text": libelle}
            termine = hasard.random() > 0.2  # ~20 % des demandes encore en cours
            ressources.append((demande, marque({
                "resourceType": "ServiceRequest", "status": "completed" if termine else "active", "intent": "order",
                "code": code_fhir, "subject": {"reference": patient}, "performer": [{"reference": laboratoire}],
                "authoredOn": prelevement.isoformat(),
            })))
            type_code, type_libelle = hasard.choice(ECHANTILLONS)
            ressources.append((echantillon, marque({
                "resourceType": "Specimen", "status": "available",
                "type": {"coding": [{"system": "http://snomed.info/sct", "code": type_code, "display": type_libelle}]},
                "subject": {"reference": patient}, "request": [{"reference": demande}],
                "collection": {"collectedDateTime": prelevement.isoformat()},
            })))
            if not termine:
                continue
            observation = {
                "resourceType": "Observation", "status": "final", "code": code_fhir,
                "subject": {"reference": patient}, "basedOn": [{"reference": demande}],
                "specimen": {"reference": echantillon}, "performer": [{"reference": laboratoire}],
                "effectiveDateTime": prelevement.isoformat(),
                "issued": (prelevement + timedelta(hours=hasard.randint(1, 48))).isoformat(),
            }
            if unite:
                observation["valueQuantity"] = {"value": round(hasard.uniform(minimum, maximum), 1), "unit": unite,
                                                "system": "http://unitsofmeasure.org", "code": unite}
            else:
                observation["valueString"] = "Positif" if hasard.random() < 0.15 else "Négatif"
            ressources.append((resultat, marque(observation)))
            ressources.append((urn(), marque({
                "resourceType": "DiagnosticReport", "status": "final", "code": code_fhir,
                "subject": {"reference": patient}, "basedOn": [{"reference": demande}],
                "specimen": [{"reference": echantillon}], "result": [{"reference": resultat}],
                "effectiveDateTime": prelevement.isoformat(), "issued": observation["issued"],
            })))
    print(f"Transaction OpenELIS : {fhir.transaction(ressources)} ressources créées")
    for ressource in ("Organization", "Patient", "ServiceRequest", "Specimen", "Observation", "DiagnosticReport"):
        print(f"  {ressource} : {fhir.compter(ressource)}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--profil", required=True, choices=["ihris", "openelis"])
    p.add_argument("--url", required=True, help="base FHIR, ex. http://localhost:8094/fhir")
    p.add_argument("--utilisateur")
    p.add_argument("--mot-de-passe")
    p.add_argument("--patients", "--personnel", dest="nombre", type=int, default=30,
                   help="nombre de patients (openelis) ou de membres du personnel (ihris)")
    p.add_argument("--graine", type=int, default=None, help="graine aléatoire (reproductible)")
    a = p.parse_args()
    fhir = Fhir(a.url, a.utilisateur, a.mot_de_passe)
    version = fhir.appel("GET", "/metadata").get("fhirVersion", "?")
    print(f"Serveur FHIR {a.url} (version {version})")
    hasard = random.Random(a.graine)
    if a.profil == "ihris":
        profil_ihris(fhir, hasard, a.nombre)
    else:
        profil_openelis(fhir, hasard, a.nombre)
    print("Terminé.")


if __name__ == "__main__":
    main()
