"""Diagramme du modèle en étoile des marts, généré par dbterd à partir de la documentation dbt.

dbterd lit manifest.json et catalog.json (publiés par la tâche documentation_dbt) : les tables
viennent du catalogue, les liens des tests « relationships » déclarés dans models/marts/*/_*.yml.
Un lien qui n'est pas déclaré par un test n'apparaît pas sur le diagramme.

Deux fichiers sont écrits dans le dossier diagrammes/ du projet (monté depuis l'hôte) :
  - modele_etoile.md   : diagramme Mermaid (aperçu Markdown de VS Code, GitHub, mermaid.live) ;
  - modele_etoile.dbml : à coller dans dbdiagram.io.
"""
import logging
import subprocess
import tempfile
from pathlib import Path

from outils_airflow.documentation_dbt import DOSSIER_DOCS

logger = logging.getLogger(__name__)

DBTERD = '/home/airflow/dbterd_venv/bin/dbterd'
DOSSIER_DIAGRAMMES = Path('/opt/airflow/diagrammes')
# Schémas des marts : marts_commun, marts_clinique... (voir dbt_project.yml)
SELECTION = 'schema:marts_'


def _dbterd(cible, dossier_sortie):
    """Lance dbterd pour une cible (mermaid, dbml) et renvoie le texte produit."""
    subprocess.run(
        [DBTERD, 'run', '-ad', str(DOSSIER_DOCS), '-o', str(dossier_sortie),
         '-t', cible, '-s', SELECTION, '-enf', 'table'],
        check=True, capture_output=True, text=True, cwd=dossier_sortie,
    )
    fichiers = list(Path(dossier_sortie).glob('output.*'))
    if len(fichiers) != 1:
        raise RuntimeError(f"dbterd {cible} : fichier de sortie introuvable dans {dossier_sortie}")
    contenu = fichiers[0].read_text(encoding='utf-8')
    fichiers[0].unlink()
    return contenu


def _ecrire(nom, contenu):
    """Écrit sous un nom temporaire puis renomme : un lecteur ne voit jamais un fichier à moitié écrit."""
    temporaire = DOSSIER_DIAGRAMMES / f'.{nom}.tmp'
    temporaire.write_text(contenu, encoding='utf-8')
    temporaire.replace(DOSSIER_DIAGRAMMES / nom)


def generer_diagramme(date_run):
    """Génère modele_etoile.md (Mermaid) et modele_etoile.dbml ; renvoie le nombre de liens."""
    DOSSIER_DIAGRAMMES.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as dossier:
        mermaid = _dbterd('mermaid', dossier)
        dbml = _dbterd('dbml', dossier)

    nb_liens = sum(1 for ligne in mermaid.splitlines() if '--' in ligne and '"' in ligne)
    _ecrire('modele_etoile.md', (
        '# Modèle en étoile des marts\n\n'
        f'Généré automatiquement par dbterd (DAG data_lake_pipeline, run du {date_run}). '
        'Ne pas modifier à la main : les liens viennent des tests `relationships` '
        'de `dbt/models/marts/*/_*.yml`.\n\n'
        f'```mermaid\n{mermaid.strip()}\n```\n'
    ))
    _ecrire('modele_etoile.dbml', dbml)
    logger.info("Diagramme des marts écrit dans %s (%d liens)", DOSSIER_DIAGRAMMES, nb_liens)
    return nb_liens
