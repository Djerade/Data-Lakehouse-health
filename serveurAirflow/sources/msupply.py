"""Client d'extraction mSupply (serveur mSupply « classique »), en lecture seule, via l'API REST v4.

API : <serveur>/api/v4/...
Authentification : POST /api/v4/login avec {username, password, loginType}. Le serveur répond avec
un cookie de session (JWT, valable 2 heures), gardé automatiquement par la session HTTP.

Deux types de compte, selon la famille :
- stock, factures_clients : un CONTACT d'un nom de magasin (loginType « invoice ») ;
- factures_magasin       : un UTILISATEUR mSupply (loginType « storeInvoice »), qui lit les factures
                           confirmées de son magasin par défaut entre deux dates.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientMsupply("https://msupply.org:2048", "contact", "mot_de_passe") as msupply:
        stock = msupply.extraire_stock()
"""
from __future__ import annotations

import logging
from datetime import date
from typing import Any, Final, Literal

import requests

from commun.http import DELAIS, ErreurApi, creer_session, message_erreur

logger = logging.getLogger(__name__)

Document = dict[str, Any]
TypeConnexion = Literal["invoice", "storeInvoice"]

CONNEXION_CONTACT: Final = "invoice"
CONNEXION_UTILISATEUR: Final = "storeInvoice"


class ClientMsupply:
    """Accès en lecture à l'API REST v4 d'un serveur mSupply (session ouverte à la première requête)."""

    def __init__(
        self,
        url: str,
        utilisateur: str,
        mot_de_passe: str,
        *,
        type_connexion: TypeConnexion = CONNEXION_CONTACT,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not utilisateur or not mot_de_passe:
            raise ValueError("L'URL, l'utilisateur et le mot de passe mSupply sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/api/v4"
        self._identifiants = {"username": utilisateur, "password": mot_de_passe, "loginType": type_connexion}
        self._type_connexion = type_connexion
        self._session = session or creer_session()
        self._session.headers.update({"Accept": "application/json"})
        self._connecte = False

    def __enter__(self) -> ClientMsupply:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire_stock(self) -> list[Document]:
        """Lignes de stock des articles des listes de réquisition du client (lots, péremption, quantités)."""
        self._exiger(CONNEXION_CONTACT)
        lignes = self._get("stock")
        logger.info("mSupply stock : %d lignes", len(lignes))
        return lignes

    def extraire_factures_clients(self) -> list[Document]:
        """Factures confirmées pas encore reçues, accusées ou annulées, avec leurs lignes."""
        self._exiger(CONNEXION_CONTACT)
        resume = self._get("customerInvoice")
        # La liste ne donne que l'en-tête de chaque facture : on lit le détail une par une
        factures = [self._get(f"customerInvoice/{_numero(facture)}") for facture in resume]
        logger.info("mSupply factures clients : %d", len(factures))
        return factures

    def extraire_factures_magasin(self, debut: str | date, fin: str | date) -> list[Document]:
        """Factures confirmées et non annulées du magasin par défaut, confirmées entre deux dates."""
        self._exiger(CONNEXION_UTILISATEUR)
        factures = self._get("storeCustomerInvoice", {"startDate": _date_iso(debut), "endDate": _date_iso(fin)})
        logger.info("mSupply factures du magasin : %d", len(factures))
        return factures

    def _exiger(self, type_connexion: str) -> None:
        if self._type_connexion != type_connexion:
            raise ValueError(f"Cette extraction demande une connexion de type {type_connexion!r}.")

    def _connecter(self) -> None:
        url = f"{self._url_api}/login"
        reponse = self._session.post(url, json=self._identifiants, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("mSupply", reponse.status_code, message_erreur(reponse), url)
        self._connecte = True

    def _get(self, chemin: str, parametres: dict[str, str] | None = None) -> Any:
        if not self._connecte:
            self._connecter()
        url = f"{self._url_api}/{chemin}"
        reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if reponse.status_code == 401:  # session expirée (2 h) : on se reconnecte une fois
            self._connecter()
            reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("mSupply", reponse.status_code, message_erreur(reponse), url)
        return reponse.json()


def _numero(facture: Document) -> Any:
    for cle in ("invoiceNumber", "invoice_num", "number"):
        if cle in facture:
            return facture[cle]
    raise KeyError(f"Numéro de facture introuvable dans {sorted(facture)}")


def _date_iso(valeur: str | date) -> str:
    return valeur.isoformat() if isinstance(valeur, date) else date.fromisoformat(valeur.strip()).isoformat()
