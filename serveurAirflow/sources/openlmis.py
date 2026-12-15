"""Client d'extraction OpenLMIS v3 (logistique des produits de santé), en lecture seule.

Authentification OAuth2 (service auth d'OpenLMIS) :
    POST <serveur>/api/oauth/token (formulaire grant_type=password, username, password)
    avec l'identifiant et le secret du client OAuth en authentification Basic
    (par défaut « user-client » / « changeme » : à changer en production).
Le jeton obtenu est envoyé ensuite en « Authorization: Bearer <jeton> ». Il est redemandé
automatiquement s'il expire pendant l'extraction (réponse 401).

Familles extraites :
- etablissements, programmes, produits, zones_geographiques, periodes : données de référence ;
- requisitions : réquisitions (commandes des établissements), filtrables par date de modification.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientOpenLmis("https://lmis.org", "lecteur", "mot_de_passe") as lmis:
        requisitions = lmis.extraire("requisitions", depuis=datetime(2026, 1, 1))
"""
from __future__ import annotations

import logging
from collections.abc import Iterator, Mapping
from datetime import date, datetime, timezone
from typing import Any, Final

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

Document = dict[str, Any]

TAILLE_PAGE: Final = 200
CLIENT_OAUTH_DEFAUT: Final = ("user-client", "changeme")

# Famille -> (chemin de l'API, accepte un filtre de date de modification)
FAMILLES: Final[Mapping[str, tuple[str, bool]]] = {
    "etablissements": ("facilities", False),
    "programmes": ("programs", False),
    "produits": ("orderables", False),
    "zones_geographiques": ("geographicZones", False),
    "periodes": ("processingPeriods", False),
    "requisitions": ("requisitions/search", True),
}


class ClientOpenLmis:
    """Accès en lecture à l'API d'OpenLMIS v3, authentifié par jeton OAuth2."""

    def __init__(
        self,
        url: str,
        utilisateur: str,
        mot_de_passe: str,
        *,
        client_oauth: tuple[str, str] = CLIENT_OAUTH_DEFAUT,
        taille_page: int = TAILLE_PAGE,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not utilisateur or not mot_de_passe:
            raise ValueError("L'URL, l'utilisateur et le mot de passe OpenLMIS sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/api"
        self._identifiants = {"username": utilisateur, "password": mot_de_passe}
        self._client_oauth = client_oauth
        self._taille_page = taille_page
        self._session = session or creer_session()
        self._session.headers.update({"Accept": "application/json"})
        self._jeton: str | None = None

    def __enter__(self) -> ClientOpenLmis:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire(self, famille: str, depuis: datetime | date | None = None) -> list[Document]:
        """Tous les éléments d'une famille. « depuis » ne s'applique qu'aux réquisitions."""
        if famille not in FAMILLES:
            raise ValueError(f"Famille OpenLMIS inconnue : {famille!r}. Autorisées : {sorted(FAMILLES)}")
        chemin, filtrable = FAMILLES[famille]
        parametres = {"modifiedDateFrom": _format_openlmis(depuis)} if filtrable and depuis is not None else {}
        elements = [element for page in self._pages(chemin, parametres) for element in page]
        logger.info("OpenLMIS %s : %d éléments", famille, len(elements))
        return elements

    def _pages(self, chemin: str, parametres: Mapping[str, Any]) -> Iterator[list[Document]]:
        """Pagination Spring : pages numérotées à partir de 0, jusqu'à « last ».

        Certaines routes (ex. programs) renvoient une simple liste, sans pagination.
        """
        page = 0
        while True:
            donnees = self._get(chemin, {**parametres, "page": page, "size": self._taille_page})
            if isinstance(donnees, list):
                yield donnees
                return
            yield donnees.get("content", [])
            if donnees.get("last", True):
                return
            page += 1

    def _get(self, chemin: str, parametres: Mapping[str, Any]) -> Any:
        url = f"{self._url_api}/{chemin}"
        reponse = self._session.get(url, params=parametres, headers=self._entete(), timeout=DELAIS)
        if reponse.status_code == 401:  # jeton expiré : on en redemande un, une seule fois
            self._jeton = None
            reponse = self._session.get(url, params=parametres, headers=self._entete(), timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("OpenLMIS", reponse.status_code, message_erreur(reponse), url)
        return reponse.json()

    def _entete(self) -> dict[str, str]:
        if self._jeton is None:
            self._jeton = self._demander_jeton()
        return {"Authorization": f"Bearer {self._jeton}"}

    def _demander_jeton(self) -> str:
        url = f"{self._url_api}/oauth/token"
        reponse = self._session.post(
            url,
            # Identifiants dans le corps du formulaire, pas dans l'URL : ils ne finissent pas dans les journaux
            data={"grant_type": "password", **self._identifiants},
            auth=self._client_oauth,
            timeout=DELAIS,
        )
        if not reponse.ok:
            raise ErreurApi("OpenLMIS", reponse.status_code, message_erreur(reponse), url)
        return reponse.json()["access_token"]


def _format_openlmis(moment: datetime | date) -> str:
    """Date-heure ISO 8601 en UTC, ex. 2026-11-08T00:00:00Z."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)
    elif moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
