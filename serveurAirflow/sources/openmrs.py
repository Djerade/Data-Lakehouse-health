"""Source OpenMRS / Bahmni (dossier patient), lue par l'API FHIR R4 du module fhir2.

API : <serveur>/openmrs/ws/fhir2/R4/<Ressource> (Bahmni embarque OpenMRS : même adresse).
Authentification : Basic (compte OpenMRS en lecture, ex. admin / Admin123 sur une démo).

Les données sont extraites complètes, données personnelles des patients comprises : le bucket raw
et les tables raw_openmrs doivent être protégés en conséquence.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from sources.fhir import ClientFhir

CHEMIN_FHIR: Final = "/openmrs/ws/fhir2/R4"

# Famille -> ressource FHIR
FAMILLES: Final[Mapping[str, str]] = {
    "patients": "Patient",
    "rencontres": "Encounter",
    "observations": "Observation",
    "conditions": "Condition",
    "prescriptions": "MedicationRequest",
    "sites": "Location",
}


def client_openmrs(url: str, utilisateur: str, mot_de_passe: str, chemin_fhir: str = CHEMIN_FHIR) -> ClientFhir:
    """Client FHIR d'un serveur OpenMRS/Bahmni ; url = adresse du serveur, ex. http://hote:8092."""
    if not utilisateur or not mot_de_passe:
        raise ValueError("L'utilisateur et le mot de passe OpenMRS sont obligatoires.")
    return ClientFhir(f"{url.rstrip('/')}{chemin_fhir}", utilisateur, mot_de_passe, nom="OpenMRS")
