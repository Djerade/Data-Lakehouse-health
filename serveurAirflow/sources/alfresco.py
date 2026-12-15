"""Client d'extraction Alfresco (gestion documentaire), en lecture seule, via l'API REST v1.

API : <serveur>/alfresco/api/-default-/public/alfresco/versions/1/nodes/<id>/children
Authentification : Basic (compte de service avec un accès en lecture aux dossiers voulus).

Le client parcourt l'arborescence à partir d'un dossier (navigation dossier par dossier) et renvoie
les MÉTADONNÉES des documents : nom, chemin, type MIME, taille, dates, auteur, propriétés.
Le contenu des fichiers n'est pas téléchargé, sauf appel explicite à telecharger_contenu().

Le client ne dépend pas d'Airflow.

Exemple :
    with ClientAlfresco("https://ged.org", "lecteur", "mot_de_passe") as alfresco:
        documents = alfresco.extraire_documents("Sites/sante/documentLibrary")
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

TAILLE_PAGE: Final = 100
PROFONDEUR_MAX: Final = 20

# Raccourcis d'Alfresco : -root- (Company Home), -my- (dossier personnel), -shared- (dossier partagé)
RACINE: Final = "-root-"


class ClientAlfresco:
    """Accès en lecture à l'API REST v1 d'Alfresco, en authentification Basic."""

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
            raise ValueError("L'URL, l'utilisateur et le mot de passe Alfresco sont obligatoires.")
        self._url_api = f"{url.rstrip('/')}/alfresco/api/-default-/public/alfresco/versions/1"
        self._taille_page = taille_page
        self._session = session or creer_session()
        self._session.auth = (utilisateur, mot_de_passe)
        self._session.headers.update({"Accept": "application/json"})

    def __enter__(self) -> ClientAlfresco:
        return self

    def __exit__(self, *_: object) -> None:
        self.fermer()

    def fermer(self) -> None:
        self._session.close()

    def extraire_documents(
        self,
        chemin: str | None = None,
        depuis: datetime | date | None = None,
        *,
        profondeur_max: int = PROFONDEUR_MAX,
    ) -> list[Document]:
        """Métadonnées des documents sous un dossier, sous-dossiers compris.

        chemin : chemin relatif à Company Home (ex. "Sites/sante/documentLibrary") ; None = tout.
        depuis : ne garder que les documents modifiés depuis cette date. Toute l'arborescence est
                 quand même parcourue : la date d'un dossier ne change pas quand un document change.
        """
        seuil = _en_utc(depuis) if depuis is not None else None
        documents = []
        for noeud in self._parcourir(chemin, profondeur_max):
            if noeud.get("isFile") and (seuil is None or _date_alfresco(noeud["modifiedAt"]) >= seuil):
                documents.append(noeud)
        logger.info("Alfresco %s : %d documents", chemin or RACINE, len(documents))
        return documents

    def telecharger_contenu(self, id_noeud: str) -> bytes:
        """Contenu binaire d'un document (à réserver aux documents utiles : c'est lourd)."""
        url = f"{self._url_api}/nodes/{id_noeud}/content"
        reponse = self._session.get(url, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("Alfresco", reponse.status_code, message_erreur(reponse), url)
        return reponse.content

    def _parcourir(self, chemin: str | None, profondeur_max: int) -> Iterator[Document]:
        """Parcours en largeur des dossiers ; chaque nœud renvoyé porte son chemin complet."""
        a_visiter: list[tuple[str, str | None, int]] = [(RACINE, chemin, 0)]
        while a_visiter:
            id_dossier, chemin_relatif, profondeur = a_visiter.pop(0)
            for noeud in self._enfants(id_dossier, chemin_relatif):
                yield noeud
                if noeud.get("isFolder"):
                    if profondeur + 1 >= profondeur_max:
                        logger.warning("Alfresco : profondeur max atteinte, dossier ignoré : %s", noeud.get("name"))
                        continue
                    a_visiter.append((noeud["id"], None, profondeur + 1))

    def _enfants(self, id_dossier: str, chemin_relatif: str | None) -> Iterator[Document]:
        """Enfants directs d'un dossier, page par page (skipCount / hasMoreItems)."""
        parametres: dict[str, Any] = {
            "maxItems": self._taille_page,
            "include": "path,properties,aspectNames",
            "orderBy": "name",
        }
        if chemin_relatif:
            parametres["relativePath"] = chemin_relatif
        decalage = 0
        while True:
            liste = self._get(f"nodes/{id_dossier}/children", {**parametres, "skipCount": decalage})["list"]
            for entree in liste["entries"]:
                yield entree["entry"]
            if not liste["pagination"].get("hasMoreItems"):
                return
            decalage += liste["pagination"]["count"]

    def _get(self, chemin: str, parametres: Mapping[str, Any]) -> Document:
        url = f"{self._url_api}/{chemin}"
        reponse = self._session.get(url, params=parametres, timeout=DELAIS)
        if not reponse.ok:
            raise ErreurApi("Alfresco", reponse.status_code, message_erreur(reponse), url)
        return reponse.json()


def _date_alfresco(valeur: str) -> datetime:
    """Date Alfresco (ex. 2026-11-08T10:15:00.000+0000) en datetime UTC."""
    return datetime.strptime(valeur, "%Y-%m-%dT%H:%M:%S.%f%z").astimezone(timezone.utc)


def _en_utc(moment: datetime | date) -> datetime:
    if not isinstance(moment, datetime):
        return datetime(moment.year, moment.month, moment.day, tzinfo=timezone.utc)
    return moment.astimezone(timezone.utc) if moment.tzinfo else moment.replace(tzinfo=timezone.utc)
