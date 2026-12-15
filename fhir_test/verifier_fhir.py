#!/usr/bin/env python3
"""Vérifie une source FHIR (OpenMRS, OpenELIS, iHRIS) avec le client du pipeline : compte chaque famille.

Lancement (depuis ce dossier) :
  python3 verifier_fhir.py openmrs  http://localhost:8092 admin Admin123
  python3 verifier_fhir.py openelis http://localhost:8093
  python3 verifier_fhir.py ihris    http://localhost:8094
Prérequis : pip install requests
"""
import sys
from pathlib import Path

# Réutilise les clients du pipeline : serveurAirflow/sources/
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "serveurAirflow"))

from commun.http import ErreurApi  # noqa: E402
from sources import ihris, openelis, openmrs  # noqa: E402

SOURCES = {
    "openmrs": (openmrs.FAMILLES, openmrs.client_openmrs),
    "openelis": (openelis.FAMILLES, openelis.client_openelis),
    "ihris": (ihris.FAMILLES, ihris.client_ihris),
}


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in SOURCES:
        raise SystemExit(__doc__)
    source, url, *identifiants = sys.argv[1:]
    familles, fabrique = SOURCES[source]
    with fabrique(url, *identifiants) as client:
        for famille, ressource in familles.items():
            try:
                print(f"{famille:15} ({ressource}) : {len(client.extraire(ressource))}")
            except ErreurApi as erreur:
                print(f"{famille:15} ({ressource}) : ERREUR {erreur.statut} {erreur.message[:120]}")


if __name__ == "__main__":
    main()
