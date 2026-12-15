"""Client d'extraction DHIS2, en lecture seule.

Couvre trois familles de données de DHIS2 :
- métadonnées      : établissements, éléments de données, indicateurs, programmes... ;
- valeurs agrégées : valeurs telles que saisies (dataValueSets), extraites en incrémental (lastUpdated) ;
- tracker          : événements, et personnes suivies avec leurs inscriptions et leurs attributs.

Les attributs des personnes suivies (nom, date de naissance, téléphone...) arrivent dans la table
brute raw_dhis2.entites_suivies : ils sont pseudonymisés dans dbt (staging), qui ne garde que
les attributs autorisés (sexe, année de naissance).

Le client ne dépend pas d'Airflow : il se teste et se réutilise seul.

Exemple :
    with ClientDhis2("https://mon-dhis2.org", "d2pat_...") as dhis2:
        valeurs = dhis2.extraire_valeurs_agregees(datasets="BfMAe6Itzgt", ou="ImspTQPwCqd", depuis="2025-01-01")
"""
from __future__ import annotations

import logging
from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import date, datetime, timezone
from typing import Any, Final

import requests

from commun.http import DELAIS, creer_session, message_erreur

logger = logging.getLogger(__name__)

Parametres = Mapping[str, Any] | Sequence[tuple[str, Any]]
Document = dict[str, Any]

TAILLE_PAGE: Final = 500

# Champs collectés pour chaque type de métadonnées
CHAMPS_METADONNEES: Final[Mapping[str, str]] = {
    "organisationUnits": "id,name,code,level,path,parent[id],openingDate,closedDate,lastUpdated",
    "dataElements": "id,name,code,valueType,aggregationType,domainType,categoryCombo[id],optionSet[id],lastUpdated",
    "indicators": "id,name,code,numerator,denominator,indicatorType[id],lastUpdated",
    # dataSetElements : éléments de données de chaque formulaire
    "dataSets": "id,name,code,periodType,dataSetElements[dataElement[id]],lastUpdated",
    # Listes d'options (codes -> libellés), pour décoder les valeurs du tracker
    "optionSets": "id,name,code,valueType,options[id,code,name,sortOrder],lastUpdated",
    "categoryOptionCombos": "id,name,code,categoryCombo[id],lastUpdated",
    "programs": "id,name,code,programType,lastUpdated",
    "programStages": "id,name,program[id],lastUpdated",
    # Attributs des personnes suivies (sexe, date de naissance...) : leurs UID se choisissent ici
    "trackedEntityAttributes": "id,name,code,valueType,optionSet[id],lastUpdated",
}

CHAMPS_EVENEMENTS: Final = (
    "event,program,programStage,orgUnit,occurredAt,updatedAt,status,trackedEntity,deleted,"
    "dataValues[dataElement,value]"
)
# Attributs inclus : DONNÉES PERSONNELLES dans la table brute, pseudonymisées dans dbt
CHAMPS_ENTITES_SUIVIES: Final = (
    "trackedEntity,trackedEntityType,orgUnit,createdAt,updatedAt,deleted,"
    "attributes[attribute,value],"
    "enrollments[enrollment,program,orgUnit,enrolledAt,occurredAt,status,updatedAt,deleted]"
)

# Sélecteurs propres à l'API analytics, refusés par les autres API qui n'acceptent que des UID
SELECTEURS_ANALYTICS: Final = ("LEVEL-", "USER_", "OU_GROUP-")


class ErreurDhis2(RuntimeError):
    """Réponse en erreur de DHIS2, avec le message renvoyé par le serveur."""

    def __init__(self, statut: int, message: str, url: str) -> None:
        super().__init__(f"DHIS2 a répondu {statut} sur {url} : {message}")
        self.statut = statut
        self.message = message
        self.url = url


class ClientDhis2:
    """Accès en lecture à l'API d'un serveur DHIS2, authentifié par jeton d'accès personnel."""

    def __init__(
        self,
        url: str,
        token: str,
        *,
        taille_page: int = TAILLE_PAGE,
        session: requests.Session | None = None,
    ) -> None:
        if not url or not token:
            raise ValueError("L'URL et le jeton DHIS2 sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/api"
        self._taille_page = taille_page
        self._session = session or creer_session()
        self._session.headers.update({"Authorization": f"ApiToken {token}", "Accept": "application/json"})

    def __enter__(self) -> ClientDhis2:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    # ---------- Métadonnées ----------

    def extraire_metadonnees(self, types: Iterable[str] | None = None) -> dict[str, list[Document]]:
        """Métadonnées par type ; par défaut, tous les types de CHAMPS_METADONNEES."""
        types = list(types or CHAMPS_METADONNEES)
        inconnus = sorted(set(types) - set(CHAMPS_METADONNEES))
        if inconnus:
            raise ValueError(f"Types de métadonnées inconnus : {inconnus}. Autorisés : {sorted(CHAMPS_METADONNEES)}")

        resultat = {}
        for type_ in types:
            resultat[type_] = _aplatir(self._pages_metadonnees(type_, CHAMPS_METADONNEES[type_]))
            logger.info("DHIS2 métadonnées %s : %d éléments", type_, len(resultat[type_]))
        return resultat

    # ---------- Valeurs agrégées brutes ----------

    def extraire_valeurs_agregees(
        self,
        datasets: str | Iterable[str],
        ou: str | Iterable[str],
        depuis: str | date | datetime | None = None,
        debut: str | date | None = None,
        fin: str | date | None = None,
    ) -> list[Document]:
        """Valeurs agrégées, selon l'un des deux modes :

        - depuis       : valeurs saisies, modifiées ou supprimées depuis cette date (filtre lastUpdated),
                         pour les runs incrémentaux ;
        - debut + fin  : valeurs des PÉRIODES comprises entre ces dates (startDate / endDate), quelle
                         que soit leur date de saisie, pour le premier chargement (lastUpdated ne
                         retrouve pas des données anciennes jamais modifiées depuis).

        datasets : un ou plusieurs UID de jeux de données (séparés par ; ou liste).
        ou       : UID d'unités d'organisation ; les sous-unités sont incluses (children=true).
        Les valeurs supprimées sont renvoyées avec deleted = true, pour être retirées dans dbt.
        Une requête par jeu de données, pour limiter la taille des réponses (pas de pagination ici).
        """
        uids_datasets = _liste(datasets)
        if not uids_datasets:
            raise ValueError("Au moins un jeu de données (dataset) est obligatoire.")
        if depuis is not None:
            filtre = [("lastUpdated", _horodatage_iso(depuis))]
            mode = f"modifiées depuis {filtre[0][1]}"
        elif debut is not None and fin is not None:
            debut_iso, fin_iso = _periode(debut, fin)
            filtre = [("startDate", debut_iso), ("endDate", fin_iso)]
            mode = f"périodes du {debut_iso} au {fin_iso}"
        else:
            raise ValueError("Indiquer « depuis » (incrémental) ou « debut » et « fin » (par période).")
        unites = [("orgUnit", uid) for uid in _uids_unites(ou)]
        commun = [*filtre, ("children", "true"), ("includeDeleted", "true")]

        valeurs: list[Document] = []
        for dataset in uids_datasets:
            lot = self._get("dataValueSets.json", [("dataSet", dataset), *commun, *unites]).get("dataValues", [])
            logger.info("DHIS2 valeurs agrégées %s (%s) : %d valeurs", dataset, mode, len(lot))
            valeurs += lot
        return valeurs

    # ---------- Tracker ----------

    def extraire_evenements(
        self,
        programmes: str | Iterable[str],
        ou: str | Iterable[str],
        depuis: str | date | datetime | None = None,
        debut: str | date | None = None,
        fin: str | date | None = None,
    ) -> list[Document]:
        """Événements d'un ou plusieurs programmes, sans données d'identité, selon l'un des deux modes :

        - depuis       : créés, modifiés ou supprimés depuis cette date (updatedAfter), runs incrémentaux ;
        - debut + fin  : survenus entre ces dates (occurredAfter / occurredBefore), premier chargement.

        programmes : un ou plusieurs UID de programmes (séparés par ; ou liste).
        Les événements supprimés sont renvoyés avec deleted = true, pour être retirés dans dbt.
        Attention : les valeurs (dataValues) peuvent contenir du texte libre saisi par les soignants.
        """
        uids_programmes = _liste(programmes)
        if not uids_programmes:
            raise ValueError("Au moins un programme est obligatoire.")
        if depuis is not None:
            filtre = {"updatedAfter": _horodatage_iso(depuis)}
            mode = f"modifiés depuis {filtre['updatedAfter']}"
        elif debut is not None and fin is not None:
            debut_iso, fin_iso = _periode(debut, fin)
            filtre = {"occurredAfter": debut_iso, "occurredBefore": fin_iso}
            mode = f"survenus du {debut_iso} au {fin_iso}"
        else:
            raise ValueError("Indiquer « depuis » (incrémental) ou « debut » et « fin » (par période).")
        filtres = {**filtre, "includeDeleted": "true", "fields": CHAMPS_EVENEMENTS}

        evenements: list[Document] = []
        for programme in uids_programmes:
            lot = self._extraire_tracker("tracker/events.json", "events", programme, ou, filtres)
            logger.info("DHIS2 événements %s (%s) : %d", programme, mode, len(lot))
            evenements += lot
        return evenements

    def extraire_entites_suivies(
        self, programmes: str | Iterable[str], ou: str | Iterable[str], depuis: str | date | datetime
    ) -> list[Document]:
        """Personnes suivies créées, modifiées ou supprimées depuis « depuis » (filtre updatedAfter),
        avec leurs attributs et leurs inscriptions.

        ATTENTION : les attributs contiennent des données personnelles (nom, téléphone...) ;
        ils sont pseudonymisés dans dbt (stg_dhis2__personnes_suivies).
        """
        uids_programmes = _liste(programmes)
        if not uids_programmes:
            raise ValueError("Au moins un programme est obligatoire.")
        depuis_iso = _horodatage_iso(depuis)
        filtres = {"updatedAfter": depuis_iso, "includeDeleted": "true", "fields": CHAMPS_ENTITES_SUIVIES}

        entites: list[Document] = []
        for programme in uids_programmes:
            lot = self._extraire_tracker("tracker/trackedEntities.json", "trackedEntities", programme, ou, filtres)
            logger.info("DHIS2 personnes suivies %s depuis %s : %d", programme, depuis_iso, len(lot))
            entites += lot
        return entites

    # ---------- Accès HTTP et pagination ----------

    def _extraire_tracker(
        self, chemin: str, cle: str, programme: str, ou: str | Iterable[str], filtres: Mapping[str, str]
    ) -> list[Document]:
        if not programme:
            raise ValueError("Le programme est obligatoire.")
        elements: list[Document] = []
        for uid in _uids_unites(ou):
            parametres = {"program": programme, "orgUnit": uid, "ouMode": "DESCENDANTS", **filtres}
            elements += _aplatir(self._pages_tracker(chemin, cle, parametres))
        return elements

    def _pages_metadonnees(self, type_: str, champs: str) -> Iterator[list[Document]]:
        """Pagination des métadonnées : le pager indique le nombre total de pages."""
        page = 1
        while True:
            donnees = self._get(f"{type_}.json", {
                "fields": champs, "paging": "true", "pageSize": self._taille_page, "page": page,
            })
            yield donnees[type_]
            if page >= donnees["pager"]["pageCount"]:
                return
            page += 1

    def _pages_tracker(self, chemin: str, cle: str, parametres: Mapping[str, Any]) -> Iterator[list[Document]]:
        """Pagination du tracker : pas de total (coûteux), on suit la présence de nextPage."""
        page = 1
        while True:
            donnees = self._get(chemin, {**parametres, "page": page, "pageSize": self._taille_page})
            yield donnees[cle]
            if "nextPage" not in donnees.get("pager", {}):
                return
            page += 1

    def _get(self, chemin: str, parametres: Parametres) -> Document:
        url = f"{self._url_api}/{chemin}"
        reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurDhis2(reponse.status_code, message_erreur(reponse), url)
        return reponse.json()


# ---------- Fonctions utilitaires ----------

def _liste(valeurs: str | Iterable[str]) -> list[str]:
    elements = valeurs.split(";") if isinstance(valeurs, str) else valeurs
    return [element.strip() for element in elements if element and element.strip()]


def _uids_unites(ou: str | Iterable[str]) -> list[str]:
    """Garde les UID d'unités ; retire les sélecteurs propres à analytics (LEVEL-2, USER_ORGUNIT...)."""
    uids = [element for element in _liste(ou) if not element.startswith(SELECTEURS_ANALYTICS)]
    if not uids:
        raise ValueError(f"Aucun UID d'unité d'organisation dans {ou!r} (LEVEL-, USER_... sont ignorés ici).")
    return uids


def _periode(debut: str | date, fin: str | date) -> tuple[str, str]:
    """Valide et normalise une période en dates ISO (AAAA-MM-JJ)."""
    debut_date, fin_date = _date(debut, "debut"), _date(fin, "fin")
    if debut_date > fin_date:
        raise ValueError(f"La date de début ({debut_date}) est après la date de fin ({fin_date}).")
    return debut_date.isoformat(), fin_date.isoformat()


def _date(valeur: str | date, nom: str) -> date:
    if isinstance(valeur, date):
        return valeur
    try:
        return date.fromisoformat(valeur.strip())
    except (AttributeError, ValueError) as erreur:
        raise ValueError(f"Date {nom} invalide : {valeur!r} (format attendu AAAA-MM-JJ).") from erreur


def _horodatage_iso(valeur: str | date | datetime) -> str:
    """Valeur de lastUpdated : date ISO, ou date-heure ramenée en UTC sans fuseau (format accepté par DHIS2)."""
    if isinstance(valeur, datetime):  # avant date : datetime est une sous-classe de date
        if valeur.tzinfo:
            valeur = valeur.astimezone(timezone.utc).replace(tzinfo=None)
        return valeur.strftime("%Y-%m-%dT%H:%M:%S")
    return _date(valeur, "depuis").isoformat()


def _aplatir(pages: Iterable[list[Document]]) -> list[Document]:
    return [element for page in pages for element in page]
