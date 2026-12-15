"""Source OpenELIS Global 2 (laboratoire), lue par son serveur FHIR R4 (HAPI FHIR, « external-fhir-api »).

API : <serveur FHIR>/fhir/<Ressource>. OpenELIS y publie patients, demandes, échantillons et résultats.
Authentification : aucune sur l'installation par défaut, Basic ou Bearer si un proxy la demande.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Final

from sources.fhir import ClientFhir

CHEMIN_FHIR: Final = "/fhir"

# Famille -> ressource FHIR
FAMILLES: Final[Mapping[str, str]] = {
    "patients": "Patient",
    "demandes": "ServiceRequest",
    "echantillons": "Specimen",
    "resultats": "Observation",
    "rapports": "DiagnosticReport",
    "laboratoires": "Organization",
}


def client_openelis(
    url: str, utilisateur: str | None = None, mot_de_passe: str | None = None, *,
    jeton: str | None = None, chemin_fhir: str = CHEMIN_FHIR,
) -> ClientFhir:
    """Client FHIR d'OpenELIS ; url = adresse du serveur FHIR, ex. http://hote:8093."""
    return ClientFhir(f"{url.rstrip('/')}{chemin_fhir}", utilisateur, mot_de_passe, jeton=jeton, nom="OpenELIS")
