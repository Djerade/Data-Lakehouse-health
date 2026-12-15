"""Outils HTTP communs aux clients des sources (DHIS2, SENAITE, Frappe, OpenLMIS...)."""
from __future__ import annotations

from collections.abc import Collection
from typing import Final

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DELAI_CONNEXION_S: Final = 10
DELAI_LECTURE_S: Final = 300
DELAIS: Final = (DELAI_CONNEXION_S, DELAI_LECTURE_S)


class ErreurApi(RuntimeError):
    """Réponse en erreur d'une API source, avec le message renvoyé par le serveur."""

    def __init__(self, source: str, statut: int, message: str, url: str) -> None:
        super().__init__(f"{source} a répondu {statut} sur {url} : {message}")
        self.source = source
        self.statut = statut
        self.message = message
        self.url = url


def creer_session(methodes_reessayees: Collection[str] = ("GET",)) -> requests.Session:
    """Session HTTP qui réessaie les erreurs passagères (429, 5xx, coupures réseau).

    Seules les méthodes sans effet de bord sont réessayées : GET par défaut. Une API qui lit
    en POST (GraphQL) peut ajouter POST.
    """
    reprises = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(m.upper() for m in methodes_reessayees),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=reprises))
    session.mount("http://", HTTPAdapter(max_retries=reprises))
    return session


def message_erreur(reponse: requests.Response) -> str:
    """Message d'erreur renvoyé par le serveur, en JSON si possible, sinon le début du texte."""
    try:
        return reponse.json().get("message") or reponse.text[:500]
    except ValueError:
        return reponse.text[:500]
