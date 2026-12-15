"""Publication de la documentation dbt (dbt docs generate) pour l'interface Airflow.

Cosmos lance « dbt docs generate » dans une copie temporaire du projet ; ce callback copie ensuite
le site généré dans le volume partagé dbt_docs, lu par le plugin Cosmos de l'api-server
(variable AIRFLOW__COSMOS__DBT_DOCS_PROJECTS du docker-compose).
"""
import logging
import shutil
from pathlib import Path

logger = logging.getLogger(__name__)

DOSSIER_DOCS = Path('/opt/airflow/dbt_docs')
FICHIERS_DOCS = ('index.html', 'manifest.json', 'catalog.json')


def publier_docs(dossier_projet, **_):
    """Copie index.html, manifest.json et catalog.json de <projet>/target dans le volume dbt_docs.

    Chaque fichier est d'abord écrit sous un nom temporaire puis renommé : l'interface ne lit
    jamais un fichier à moitié copié.
    """
    cible = Path(dossier_projet) / 'target'
    DOSSIER_DOCS.mkdir(parents=True, exist_ok=True)
    for nom in FICHIERS_DOCS:
        temporaire = DOSSIER_DOCS / f'.{nom}.tmp'
        shutil.copyfile(cible / nom, temporaire)
        temporaire.replace(DOSSIER_DOCS / nom)
    logger.info("Documentation dbt publiée dans %s", DOSSIER_DOCS)
