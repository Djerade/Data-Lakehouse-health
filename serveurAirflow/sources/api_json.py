"""Client d'extraction REST JSON générique, configurable, pour les sources sans client dédié (EIOS, HAYA...).

Chaque famille est décrite par un dictionnaire (en général dans une Variable Airflow JSON) :
    {
      "chemin": "/api/v1/articles",          # obligatoire, relatif à l'URL de base
      "cle_liste": "data.items",             # où se trouve la liste dans la réponse (absent : la réponse EST la liste)
      "pagination": "page",                  # "page", "offset", "suivant" (lien next) ou "aucune" (défaut)
      "param_page": "page", "premiere_page": 1,       # pagination « page »
      "param_offset": "offset",                       # pagination « offset »
      "param_taille": "size", "taille": 100,          # taille de page (page et offset)
      "cle_suivant": "next",                 # pagination « suivant » : URL de la page suivante dans la réponse
      "param_depuis": "updatedSince",        # incrémental : paramètre recevant la date ISO (facultatif)
      "params": {"lang": "fr"}               # paramètres fixes (facultatif)
    }

Authentification : jeton (en-tête « Authorization: Bearer <jeton> », ou un autre en-tête, ex. X-API-Key),
ou Basic (utilisateur, mot de passe).

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientApiJson("EIOS", "https://api.exemple.org", jeton="...") as api:
        articles = api.extraire({"chemin": "/articles", "cle_liste": "items", "pagination": "page"})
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

PAGINATIONS: Final = frozenset({"aucune", "page", "offset", "suivant"})
PAGES_MAX: Final = 10_000  # garde-fou contre une pagination qui ne s'arrête jamais


class ClientApiJson:
    """Lecture d'une API REST JSON décrite par configuration."""

    def __init__(
        self,
        nom: str,
        url: str,
        *,
        jeton: str | None = None,
        entete_jeton: str = "Authorization",
        utilisateur: str | None = None,
        mot_de_passe: str | None = None,
        session: requests.Session | None = None,
    ) -> None:
        if not url:
            raise ValueError(f"L'URL de l'API {nom} est obligatoire.")
        self._nom = nom
        self._url = url.rstrip("/") + "/"
        self._session = session or creer_session()
        self._session.headers.update({"Accept": "application/json"})
        if jeton:
            self._session.headers[entete_jeton] = f"Bearer {jeton}" if entete_jeton == "Authorization" else jeton
        elif utilisateur and mot_de_passe:
            self._session.auth = (utilisateur, mot_de_passe)

    def __enter__(self) -> ClientApiJson:
        return self

    def __exit__(self, *_: object) -> None:
        self._session.close()

    def extraire(self, config: Mapping[str, Any], depuis: datetime | date | None = None) -> list[Document]:
        """Tous les éléments d'un point d'accès, page après page."""
        if not config.get("chemin"):
            raise ValueError(f"{self._nom} : « chemin » manquant dans la configuration {dict(config)}")
        pagination = config.get("pagination", "aucune")
        if pagination not in PAGINATIONS:
            raise ValueError(f"{self._nom} : pagination {pagination!r} inconnue. Autorisées : {sorted(PAGINATIONS)}")

        params: dict[str, Any] = dict(config.get("params") or {})
        if depuis is not None and config.get("param_depuis"):
            params[config["param_depuis"]] = _format_iso(depuis)
        url = urljoin(self._url, str(config["chemin"]).lstrip("/"))
        elements = [e for page in self._pages(url, params, config, pagination) for e in page]
        logger.info("%s %s : %d éléments", self._nom, config["chemin"], len(elements))
        return elements

    def _pages(
        self, url: str, params: dict[str, Any], config: Mapping[str, Any], pagination: str
    ) -> Iterator[list[Document]]:
        taille = int(config.get("taille", 100))
        if pagination in ("page", "offset"):
            params[config.get("param_taille", "size")] = taille
        page = int(config.get("premiere_page", 1))
        decalage = 0
        for _ in range(PAGES_MAX):
            if pagination == "page":
                params[config.get("param_page", "page")] = page
            elif pagination == "offset":
                params[config.get("param_offset", "offset")] = decalage
            donnees = self._get(url, params)
            elements = _extraire_liste(donnees, config.get("cle_liste"), self._nom)
            yield elements

            if pagination == "aucune" or not elements:
                return
            if pagination == "suivant":
                suivant = _valeur(donnees, config.get("cle_suivant", "next"))
                if not suivant:
                    return
                url, params = urljoin(self._url, suivant), {}
            elif len(elements) < taille:  # dernière page incomplète
                return
            page += 1
            decalage += len(elements)
        raise RuntimeError(f"{self._nom} : plus de {PAGES_MAX} pages, pagination mal configurée ?")

    def _get(self, url: str, params: Mapping[str, Any]) -> Any:
        reponse = self._session.get(url, params=params or None, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi(self._nom, reponse.status_code, message_erreur(reponse), url)
        try:
            return reponse.json()
        except ValueError as erreur:
            raise ErreurApi(self._nom, reponse.status_code, "réponse non JSON", url) from erreur


def _valeur(donnees: Any, chemin: str | None) -> Any:
    """Valeur à un chemin pointé, ex. « data.items » ; None si absent."""
    for cle in (chemin or "").split(".") if chemin else []:
        if not isinstance(donnees, Mapping):
            return None
        donnees = donnees.get(cle)
    return donnees


def _extraire_liste(donnees: Any, cle_liste: str | None, nom: str) -> list[Document]:
    liste = _valeur(donnees, cle_liste) if cle_liste else donnees
    if liste is None:
        return []
    if not isinstance(liste, list):
        raise ValueError(f"{nom} : la réponse ne contient pas de liste en « {cle_liste or '(racine)'} »")
    return liste


def _format_iso(moment: datetime | date) -> str:
    """Date-heure ISO 8601 en UTC, ex. 2026-11-08T00:00:00Z."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)
    elif moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
