"""Client d'extraction Open mSupply, en lecture seule, via l'API GraphQL.

API : POST <serveur>/graphql
Authentification : requête GraphQL authToken(username, password), qui renvoie un jeton envoyé
ensuite en « Authorization: Bearer <jeton> ».

Familles extraites :
- magasins : liste des magasins (stores) accessibles au compte ;
- articles, stock, mouvements (factures : réceptions, expéditions, prescriptions...), requisitions :
  données d'UN magasin, d'où le paramètre store_id.

Les requêtes demandent une liste de champs fixe (GraphQL l'exige). Elles suivent le schéma
d'Open mSupply 2.x : un champ absent de votre version provoque une erreur explicite, il suffit
alors de le retirer de CHAMPS ci-dessous.

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientOpenMsupply("https://omsupply.org:8000", "lecteur", "mot_de_passe") as oms:
        for magasin in oms.magasins_accessibles():
            stock = oms.extraire("stock", store_id=magasin["id"])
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

TAILLE_PAGE: Final = 500

# Champs demandés pour chaque famille (types *Node du schéma GraphQL)
CHAMPS: Final[Mapping[str, str]] = {
    "magasins": "id code storeName siteId isDisabled createdDate",
    "articles": "id code name unitName strength defaultPackSize isVaccine atcCategory msupplyUniversalCode",
    "stock": (
        "id itemId itemName storeId batch expiryDate manufactureDate packSize "
        "availableNumberOfPacks totalNumberOfPacks costPricePerPack sellPricePerPack "
        "locationId locationName supplierName onHold"
    ),
    "mouvements": (
        "id invoiceNumber type status otherPartyId otherPartyName theirReference comment "
        "createdDatetime allocatedDatetime pickedDatetime shippedDatetime deliveredDatetime "
        "receivedDatetime verifiedDatetime cancelledDatetime "
        "lines { nodes { id itemId itemCode itemName batch expiryDate packSize numberOfPacks "
        "costPricePerPack sellPricePerPack totalBeforeTax totalAfterTax } }"
    ),
    "requisitions": (
        "id requisitionNumber type status otherPartyId otherPartyName programName orderType "
        "isEmergency createdDatetime sentDatetime finalisedDatetime "
        "lines { nodes { id itemId itemName requestedQuantity supplyQuantity approvedQuantity "
        "averageMonthlyConsumption availableStockOnHand suggestedQuantity } }"
    ),
}

# Famille -> (requête GraphQL, filtre de date de création pour l'incrémental, ou None)
REQUETES: Final[Mapping[str, tuple[str, str | None]]] = {
    "magasins": ("stores", None),
    "articles": ("items", None),
    "stock": ("stockLines", None),
    "mouvements": ("invoices", "createdDatetime"),
    "requisitions": ("requisitions", "createdDatetime"),
}
FAMILLES_PAR_MAGASIN: Final = frozenset(REQUETES) - {"magasins"}

REQUETE_MES_MAGASINS: Final = "query { me { ... on UserNode { stores { nodes { id code name } } } } }"

REQUETE_JETON: Final = """
query authToken($username: String!, $password: String!) {
  authToken(username: $username, password: $password) {
    ... on AuthToken { token }
    ... on AuthTokenError { error { description } }
  }
}
"""


class ClientOpenMsupply:
    """Accès en lecture à l'API GraphQL d'Open mSupply, authentifié par jeton."""

    def __init__(
        self,
        url: str,
        utilisateur: str,
        mot_de_passe: str,
        *,
        taille_page: int = TAILLE_PAGE,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not utilisateur or not mot_de_passe:
            raise ValueError("L'URL, l'utilisateur et le mot de passe Open mSupply sont obligatoires.")
        self._url = f"{url.rstrip('/')}/graphql"
        self._identifiants = {"username": utilisateur, "password": mot_de_passe}
        self._taille_page = taille_page
        # Les requêtes GraphQL sont en POST mais ne modifient rien : on peut les réessayer
        self._session = session or creer_session(methodes_reessayees=("GET", "POST"))
        self._session.headers.update({"Accept": "application/json"})
        self._jeton: str | None = None

    def __enter__(self) -> ClientOpenMsupply:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire(
        self, famille: str, *, store_id: str | None = None, depuis: datetime | date | None = None
    ) -> list[Document]:
        """Tous les éléments d'une famille ; store_id est obligatoire sauf pour « magasins ».

        « depuis » (date de création) ne s'applique qu'aux mouvements et aux réquisitions.
        """
        if famille not in REQUETES:
            raise ValueError(f"Famille Open mSupply inconnue : {famille!r}. Autorisées : {sorted(REQUETES)}")
        if famille in FAMILLES_PAR_MAGASIN and not store_id:
            raise ValueError(f"La famille {famille!r} demande un store_id.")

        requete, champ_date = REQUETES[famille]
        filtre = {champ_date: {"afterOrEqualTo": _format_iso(depuis)}} if champ_date and depuis else None
        elements = list(self._pages(requete, CHAMPS[famille], store_id, filtre))
        logger.info("Open mSupply %s (magasin %s) : %d éléments", famille, store_id or "-", len(elements))
        return elements

    def magasins_accessibles(self) -> list[Document]:
        """Magasins auxquels le compte a accès ({id, code, name}).

        « magasins » liste TOUS les magasins du site ; les données d'un magasin sans accès
        sont refusées (Forbidden). C'est donc cette liste qu'il faut parcourir.
        """
        return self._executer(REQUETE_MES_MAGASINS, {})["me"]["stores"]["nodes"]

    def _pages(
        self, requete: str, champs: str, store_id: str | None, filtre: Document | None
    ) -> Iterator[Document]:
        """Pagination par décalage (page: {first, offset}) jusqu'à atteindre totalCount."""
        arguments, variables = ["page: {first: $first, offset: $offset}"], ["$first: Int!", "$offset: Int!"]
        if store_id:
            arguments.append("storeId: $storeId")
            variables.append("$storeId: String!")
        if filtre:
            arguments.append("filter: $filter")
            variables.append(f"$filter: {_type_filtre(requete)}")
        texte = (
            f"query extraction({', '.join(variables)}) {{ "
            f"{requete}({', '.join(arguments)}) {{ ... on {_type_connecteur(requete)} {{ totalCount nodes {{ {champs} }} }} }} }}"
        )

        decalage = 0
        while True:
            valeurs: Document = {"first": self._taille_page, "offset": decalage}
            if store_id:
                valeurs["storeId"] = store_id
            if filtre:
                valeurs["filter"] = filtre
            resultat = self._executer(texte, valeurs)[requete]
            noeuds = resultat.get("nodes", [])
            yield from noeuds
            decalage += len(noeuds)
            if not noeuds or decalage >= resultat.get("totalCount", 0):
                return

    def _executer(self, requete: str, variables: Mapping[str, Any]) -> Document:
        donnees = self._poster(requete, variables, authentifie=True)
        if _jeton_refuse(donnees):  # jeton expiré : on en redemande un, une seule fois
            self._jeton = None
            donnees = self._poster(requete, variables, authentifie=True)
        if donnees.get("errors"):
            # GraphQL répond 200 même en erreur : un refus de droits devient un 403 explicite
            statut = 403 if _acces_refuse(donnees) else 200
            raise ErreurApi("Open mSupply", statut, _messages(donnees["errors"]), self._url)
        return donnees["data"]

    def _poster(self, requete: str, variables: Mapping[str, Any], *, authentifie: bool) -> Document:
        entetes = {"Authorization": f"Bearer {self._obtenir_jeton()}"} if authentifie else {}
        reponse = self._session.post(
            self._url, json={"query": requete, "variables": dict(variables)}, headers=entetes, timeout=DELAIS
        )
        if not reponse.ok:
            raise ErreurApi("Open mSupply", reponse.status_code, message_erreur(reponse), self._url)
        return reponse.json()

    def _obtenir_jeton(self) -> str:
        if self._jeton is None:
            donnees = self._poster(REQUETE_JETON, self._identifiants, authentifie=False)
            resultat = (donnees.get("data") or {}).get("authToken") or {}
            if "token" not in resultat:
                erreur = (resultat.get("error") or {}).get("description") or _messages(donnees.get("errors", []))
                raise ErreurApi("Open mSupply", 401, f"connexion refusée : {erreur}", self._url)
            self._jeton = resultat["token"]
        return self._jeton


def _type_connecteur(requete: str) -> str:
    """Type de la réponse paginée, ex. stockLines -> StockLineConnector, stores -> StoreConnector."""
    singulier = requete[:-1] if requete.endswith("s") else requete
    return f"{singulier[0].upper()}{singulier[1:]}Connector"


def _type_filtre(requete: str) -> str:
    singulier = requete[:-1] if requete.endswith("s") else requete
    return f"{singulier[0].upper()}{singulier[1:]}FilterInput"


def _jeton_refuse(donnees: Document) -> bool:
    return any("auth" in str(erreur.get("message", "")).lower() for erreur in donnees.get("errors") or [])


def _acces_refuse(donnees: Document) -> bool:
    return any(str(erreur.get("message", "")).lower() == "forbidden" for erreur in donnees.get("errors") or [])


def _messages(erreurs: list[Document]) -> str:
    return " ; ".join(str(erreur.get("message", erreur)) for erreur in erreurs) or "erreur inconnue"


def _format_iso(moment: datetime | date) -> str:
    """Date-heure ISO 8601 en UTC, ex. 2026-11-08T00:00:00Z."""
    if not isinstance(moment, datetime):
        moment = datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)
    elif moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
