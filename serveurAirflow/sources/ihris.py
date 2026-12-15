"""Source iHRIS 5 (ressources humaines en santé), lue par son serveur FHIR R4 (HAPI FHIR).

iHRIS 5 stocke toutes ses données dans un serveur HAPI FHIR : on le lit directement.
API : <serveur FHIR>/fhir/<Ressource>.
Authentification : aucune sur un HAPI interne, Basic ou Bearer si un proxy la demande.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from sources.fhir import ClientFhir

CHEMIN_FHIR: Final = "/fhir"

# Famille -> ressource FHIR
FAMILLES: Final[Mapping[str, str]] = {
    "personnel": "Practitioner",
    "postes": "PractitionerRole",
    "sites": "Location",
    "organisations": "Organization",
}


def client_ihris(
    url: str, utilisateur: str | None = None, mot_de_passe: str | None = None, *,
    jeton: str | None = None, chemin_fhir: str = CHEMIN_FHIR,
) -> ClientFhir:
    """Client FHIR d'iHRIS ; url = adresse du serveur HAPI FHIR, ex. http://hote:8094."""
    return ClientFhir(f"{url.rstrip('/')}{chemin_fhir}", utilisateur, mot_de_passe, jeton=jeton, nom="iHRIS")
