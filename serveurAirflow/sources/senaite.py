"""Client d'extraction SENAITE (LIMS de laboratoire), en lecture seule, via l'API JSON.

API : <site>/@@API/senaite/v1/<type>, ex. https://labo.org/senaite/@@API/senaite/v1/AnalysisRequest
Authentification : Basic (utilisateur et mot de passe d'un compte de service en lecture).

Familles extraites :
- echantillons      : demandes d'analyse (AnalysisRequest) ;
- analyses          : analyses et résultats (Analysis) ;
- clients           : clients du laboratoire (Client) ;
- types_echantillon : types d'échantillon (SampleType) ;
- services_analyse  : services d'analyse proposés (AnalysisService).

Les données sont extraites complètes, données personnelles comprises.
Pour les retirer : ClientSenaite(..., masquer_donnees_personnelles=True). Ce filtre se base sur
le NOM des champs (voir CHAMPS_PERSONNELS) : vérifier un échantillon sur votre serveur.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientSenaite("https://labo.org/senaite", "lecteur", "mot_de_passe") as senaite:
        echantillons = senaite.extraire("echantillons", depuis=datetime(2026, 1, 1))
"""
from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Mapping
from datetime import date, datetime
from typing import Any, Final

import requests

from commun.http import DELAIS, creer_session, message_erreur

logger = logging.getLogger(__name__)

Document = dict[str, Any]

TAILLE_PAGE: Final = 100

# Famille -> type de contenu SENAITE (portal_type)
FAMILLES: Final[Mapping[str, str]] = {
    "echantillons": "AnalysisRequest",
    "analyses": "Analysis",
    "clients": "Client",
    "types_echantillon": "SampleType",
    "services_analyse": "AnalysisService",
}

# Champs retirés : leur nom évoque une donnée personnelle (patient, contact, coordonnées...)
CHAMPS_PERSONNELS: Final = re.compile(
    r"patient|contact|e-?mail|phone|fax|mobile|address|adresse|birth|naissance|gender|sex"
    r"|medical|mrn|firstname|lastname|surname|fullname|middlename|initials"
    r"|clientsampleid|clientreference|clientpatient|signature|creator|owner|author|user",
    re.IGNORECASE,
)


class ErreurSenaite(RuntimeError):
    """Réponse en erreur de SENAITE, avec le message renvoyé par le serveur."""

    def __init__(self, statut: int, message: str, url: str) -> None:
        super().__init__(f"SENAITE a répondu {statut} sur {url} : {message}")
        self.statut = statut
        self.message = message
        self.url = url


class ClientSenaite:
    """Accès en lecture à l'API JSON d'un site SENAITE, en authentification Basic."""

    def __init__(
        self,
        url: str,
        utilisateur: str,
        mot_de_passe: str,
        *,
        taille_page: int = TAILLE_PAGE,
        masquer_donnees_personnelles: bool = False,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not utilisateur or not mot_de_passe:
            raise ValueError("L'URL, l'utilisateur et le mot de passe SENAITE sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/@@API/senaite/v1"
        self._taille_page = taille_page
        self._masquer = masquer_donnees_personnelles
        self._session = session or creer_session()
        self._session.auth = (utilisateur, mot_de_passe)
        self._session.headers.update({"Accept": "application/json"})

    def __enter__(self) -> ClientSenaite:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire(self, famille: str, depuis: datetime | date | None = None) -> list[Document]:
        """Tous les éléments d'une famille, ou seulement ceux modifiés depuis une date.

        Les données sont gardées telles quelles, sauf si masquer_donnees_personnelles=True.
        """
        if famille not in FAMILLES:
            raise ValueError(f"Famille SENAITE inconnue : {famille!r}. Autorisées : {sorted(FAMILLES)}")

        parametres: dict[str, Any] = {"limit": self._taille_page, "complete": "yes"}
        if depuis is not None:
            parametres["modified_since"] = _format_senaite(depuis)

        elements = [element for page in self._pages(FAMILLES[famille], parametres) for element in page]
        if self._masquer:
            elements = [retirer_champs_personnels(element) for element in elements]
        logger.info("SENAITE %s : %d éléments", famille, len(elements))
        return elements

    def _pages(self, type_: str, parametres: Mapping[str, Any]) -> Iterator[list[Document]]:
        """Pagination : on suit le lien « next », qui contient déjà tous les paramètres."""
        url: str | None = f"{self._url_api}/{type_}"
        params: Mapping[str, Any] | None = parametres
        while url:
            donnees = self._get(url, params)
            yield donnees.get("items", [])
            url, params = donnees.get("next") or None, None

    def _get(self, url: str, parametres: Mapping[str, Any] | None) -> Document:
        reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurSenaite(reponse.status_code, message_erreur(reponse), url)
        # Sans authentification valide, SENAITE peut renvoyer la page de connexion HTML avec un code 200
        if "json" not in reponse.headers.get("Content-Type", ""):
            raise ErreurSenaite(reponse.status_code, "réponse non JSON (identifiants refusés ?)", url)
        return reponse.json()


def retirer_champs_personnels(valeur: Any) -> Any:
    """Retire récursivement les champs dont le nom évoque une donnée personnelle."""
    if isinstance(valeur, list):
        return [retirer_champs_personnels(v) for v in valeur]
    if isinstance(valeur, dict):
        return {
            cle: retirer_champs_personnels(v)
            for cle, v in valeur.items()
            if not CHAMPS_PERSONNELS.search(cle)
        }
    return valeur


def _format_senaite(moment: datetime | date) -> str:
    """Date au format accepté par modified_since : AAAAMMJJHHMMSS."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day)
    return moment.strftime("%Y%m%d%H%M%S")
