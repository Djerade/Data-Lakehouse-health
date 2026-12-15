"""Client d'extraction Frappe / Frappe HR, en lecture seule, via l'API REST.

API : <site>/api/resource/<DocType>, ex. https://rh.org/api/resource/Employee
Authentification : jeton « token <api_key>:<api_secret> », généré dans Paramètres de l'utilisateur
(compte de service avec des rôles en lecture seule).

Chaque famille est un DocType Frappe (Employee, Department...). Seuls les champs du document principal
sont renvoyés : les tables enfants (ex. lignes d'une fiche de paie) demandent une lecture document par
document, non faite ici.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientFrappe("https://rh.org", "cle_api", "secret_api") as frappe:
        employes = frappe.extraire("Employee", depuis=datetime(2026, 1, 1))
"""
from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Mapping
from datetime import date, datetime
from typing import Any, Final

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

Document = dict[str, Any]

TAILLE_PAGE: Final = 500

# DocTypes extraits par défaut (Frappe HR) : famille -> DocType
DOCTYPES: Final[Mapping[str, str]] = {
    "employes": "Employee",
    "departements": "Department",
    "postes": "Designation",
    "sites": "Branch",
    "presences": "Attendance",
    "conges": "Leave Application",
}


class ClientFrappe:
    """Accès en lecture à l'API REST d'un site Frappe, authentifié par clé et secret d'API."""

    def __init__(
        self,
        url: str,
        cle_api: str,
        secret_api: str,
        *,
        taille_page: int = TAILLE_PAGE,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not cle_api or not secret_api:
            raise ValueError("L'URL, la clé et le secret d'API Frappe sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/api/resource"
        self._taille_page = taille_page
        self._session = session or creer_session()
        self._session.headers.update({"Authorization": f"token {cle_api}:{secret_api}", "Accept": "application/json"})

    def __enter__(self) -> ClientFrappe:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire(self, doctype: str, depuis: datetime | date | None = None) -> list[Document]:
        """Tous les documents d'un DocType, ou seulement ceux modifiés depuis une date."""
        if not doctype:
            raise ValueError("Le DocType est obligatoire.")
        filtres = [["modified", ">=", _format_frappe(depuis)]] if depuis is not None else []
        documents = [document for page in self._pages(doctype, filtres) for document in page]
        logger.info("Frappe %s : %d documents", doctype, len(documents))
        return documents

    def _pages(self, doctype: str, filtres: list[list[str]]) -> Iterator[list[Document]]:
        """Pagination par décalage : on s'arrête sur une page incomplète.

        Le tri sur (modified, name) garde un ordre stable entre deux pages.
        """
        debut = 0
        while True:
            page = self._get(doctype, {
                "fields": '["*"]',
                "filters": json.dumps(filtres),
                "order_by": "modified asc, name asc",
                "limit_start": debut,
                "limit_page_length": self._taille_page,
            })
            yield page
            if len(page) < self._taille_page:
                return
            debut += self._taille_page

    def _get(self, doctype: str, parametres: Mapping[str, Any]) -> list[Document]:
        url = f"{self._url_api}/{doctype}"
        reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("Frappe", reponse.status_code, message_erreur(reponse), url)
        return reponse.json().get("data", [])


def _format_frappe(moment: datetime | date) -> str:
    """Date au format des filtres Frappe : AAAA-MM-JJ HH:MM:SS."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day)
    return moment.strftime("%Y-%m-%d %H:%M:%S")
