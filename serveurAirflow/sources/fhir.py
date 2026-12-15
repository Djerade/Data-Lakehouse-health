"""Client d'extraction FHIR R4 générique, en lecture seule (OpenMRS/Bahmni, OpenELIS, iHRIS...).

API : <base FHIR>/<Ressource>?_count=...&_lastUpdated=ge..., réponse en Bundle « searchset ».
Authentification : Basic (utilisateur, mot de passe) ou jeton Bearer, selon le serveur.

Chaque source FHIR (sources/openmrs.py, sources/openelis.py, sources/ihris.py) définit ses
familles : famille -> type de ressource FHIR (Patient, Encounter, Observation...).

Pagination : on suit le lien « next » du Bundle, qui contient déjà tous les paramètres.
Incrémental : _lastUpdated=ge<date>, la date de dernière modification de la ressource.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientFhir("http://serveur/openmrs/ws/fhir2/R4", "admin", "Admin123", nom="OpenMRS") as fhir:
        patients = fhir.extraire("Patient", depuis=datetime(2026, 1, 1))
"""
from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from datetime import date, datetime, timezone
from typing import Any, Final
from urllib.parse import urljoin

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

Document = dict[str, Any]

TAILLE_PAGE: Final = 100


class ClientFhir:
    """Accès en lecture à un serveur FHIR R4 (authentification Basic ou Bearer)."""

    def __init__(
        self,
        url_base: str,
        utilisateur: str | None = None,
        mot_de_passe: str | None = None,
        *,
        jeton: str | None = None,
        nom: str = "FHIR",
        taille_page: int = TAILLE_PAGE,
        session: requests.Session | None = None,
    ) -> None:
        if not url_base:
            raise ValueError(f"L'URL du serveur FHIR {nom} est obligatoire.")
        self._url_base = url_base.rstrip("/") + "/"
        self._nom = nom
        self._taille_page = taille_page
        self._session = session or creer_session()
        self._session.headers.update({"Accept": "application/fhir+json"})
        self._ressources_serveur: frozenset[str] | None = None
        if jeton:
            self._session.headers["Authorization"] = f"Bearer {jeton}"
        elif utilisateur and mot_de_passe:
            self._session.auth = (utilisateur, mot_de_passe)

    def __enter__(self) -> ClientFhir:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def supporte(self, ressource: str) -> bool:
        """Vrai si le serveur déclare ce type de ressource dans sa CapabilityStatement (/metadata).

        Permet d'ignorer une ressource absente d'un serveur SANS masquer une erreur de configuration :
        une mauvaise URL fait échouer /metadata (ErreurApi), au lieu de passer pour « ressource absente ».
        """
        if self._ressources_serveur is None:
            url = urljoin(self._url_base, "metadata")
            capacites = self._json(url, None)
            if capacites.get("resourceType") != "CapabilityStatement":
                raise ErreurApi(self._nom, 200, "pas de CapabilityStatement : URL FHIR incorrecte ?", url)
            self._ressources_serveur = frozenset(
                r.get("type") for rest in capacites.get("rest", []) for r in rest.get("resource", [])
            )
        return ressource in self._ressources_serveur

    def extraire(self, ressource: str, depuis: datetime | date | None = None) -> list[Document]:
        """Toutes les ressources d'un type, ou seulement celles modifiées depuis une date."""
        parametres: dict[str, Any] = {"_count": self._taille_page}
        if depuis is not None:
            parametres["_lastUpdated"] = f"ge{_format_iso(depuis)}"
        elements = [
            entree["resource"]
            for page in self._pages(ressource, parametres)
            for entree in page
            if "resource" in entree
            # Un serveur peut ajouter des OperationOutcome (avertissements) dans le Bundle
            and entree["resource"].get("resourceType") == ressource
        ]
        logger.info("%s %s : %d ressources", self._nom, ressource, len(elements))
        return elements

    def _pages(self, ressource: str, parametres: Mapping[str, Any]) -> Iterator[list[Document]]:
        url: str | None = urljoin(self._url_base, ressource)
        params: Mapping[str, Any] | None = parametres
        deja_vues: set[str] = set()
        while url:
            bundle = self._get(url, params)
            yield bundle.get("entry", [])
            suivant = next((lien["url"] for lien in bundle.get("link", []) if lien.get("relation") == "next"), None)
            # Lien relatif possible ; garde-fou contre un serveur qui renverrait toujours le même lien
            url = urljoin(self._url_base, suivant) if suivant and suivant not in deja_vues else None
            if suivant:
                deja_vues.add(suivant)
            params = None

    def _json(self, url: str, parametres: Mapping[str, Any] | None) -> Document:
        """GET et décodage JSON, avec un message clair quand le serveur ne répond pas du FHIR.

        Les redirections ne sont pas suivies : un serveur en cours de démarrage (OpenMRS) ou un refus
        d'authentification redirige souvent vers une page HTML, qui ferait sinon une erreur JSON obscure.
        """
        reponse = self._session.get(url, params=parametres, timeout=DELAIS, allow_redirects=False)
        if reponse.is_redirect:
            raise ErreurApi(
                self._nom, reponse.status_code,
                f"redirection vers {reponse.headers.get('Location')} : serveur en cours de démarrage ou identifiants refusés ?",
                url,
            )
        if not reponse.ok:
            raise ErreurApi(self._nom, reponse.status_code, _message_fhir(reponse), url)
        try:
            return reponse.json()
        except ValueError:
            raise ErreurApi(
                self._nom, reponse.status_code,
                f"réponse non JSON ({reponse.headers.get('Content-Type')}) : serveur en cours de démarrage ou URL incorrecte ?",
                url,
            ) from None

    def _get(self, url: str, parametres: Mapping[str, Any] | None) -> Document:
        donnees = self._json(url, parametres)
        if donnees.get("resourceType") != "Bundle":
            raise ErreurApi(self._nom, 200, f"réponse inattendue : {donnees.get('resourceType')}", url)
        return donnees


def _message_fhir(reponse: requests.Response) -> str:
    """Message d'un OperationOutcome FHIR, sinon le message générique."""
    try:
        issues = reponse.json().get("issue", [])
        textes = [i.get("diagnostics") or (i.get("details") or {}).get("text") for i in issues]
        return " ; ".join(t for t in textes if t) or message_erreur(reponse)
    except ValueError:
        return message_erreur(reponse)


def _format_iso(moment: datetime | date) -> str:
    """Date-heure ISO 8601 en UTC, ex. 2026-11-08T00:00:00Z."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)
    elif moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
