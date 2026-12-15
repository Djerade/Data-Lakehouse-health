"""Maintenance hebdomadaire des tables Iceberg du data lake, via Trino.

Iceberg ne supprime jamais rien de lui-même : chaque écriture ajoute des fichiers et un snapshot.
Ce DAG fait le ménage, table par table, dans cet ordre :
  1. optimize            : regroupe les petits fichiers Parquet en gros fichiers (requêtes plus rapides) ;
  2. expire_snapshots    : supprime les versions plus anciennes que la rétention (espace disque) ;
  3. remove_orphan_files : supprime les fichiers utilisés par aucune version (écritures interrompues).

Les tables sont retrouvées à chaque lancement (information_schema) : une nouvelle source est entretenue
sans modifier ce fichier. Les vues (modèles dbt matérialisés en vue) sont ignorées.

Rétention (profondeur du « voyage dans le temps ») :
  - tables brutes raw_* : 7 jours, elles peuvent de toute façon être rechargées depuis le bucket raw ;
  - autres tables (staging, marts...) : 30 jours, pour pouvoir revenir sur une erreur découverte tard.

Prérequis :
  - provider apache-airflow-providers-trino (installé dans l'image, voir Dockerfile) ;
  - connexion Airflow « trino » (Host, Port, Login), comme dbt.
"""
import logging
from datetime import datetime, timedelta

from airflow.sdk import DAG, task

logger = logging.getLogger(__name__)

CONNEXION_TRINO = 'trino'
CATALOGUE = 'iceberg'
SCHEMAS_EXCLUS = {'information_schema', 'system'}
PREFIXE_BRUT = 'raw_'
RETENTION_BRUT = '7d'
RETENTION_AUTRES = '30d'
TAILLE_FICHIER_CIBLE = '64MB'  # en dessous, un fichier est regroupé par optimize


def _hook():
    # Import ici et non en haut du fichier : ne ralentit pas le chargement du DAG
    from airflow.providers.trino.hooks.trino import TrinoHook

    return TrinoHook(trino_conn_id=CONNEXION_TRINO)


with DAG(
    'maintenance_iceberg',
    description='Ménage hebdomadaire des tables Iceberg : compactage, expiration des snapshots, fichiers orphelins',
    # Dimanche à 4 h UTC : après le run quotidien de data_lake_pipeline (minuit), pour ne pas écrire
    # dans la même table en même temps qu'un chargement
    schedule='0 4 * * 0',
    start_date=datetime(2026, 12, 1),
    catchup=False,
    # Actif dès sa création : pas besoin de l'activer à la main dans l'interface
    is_paused_upon_creation=False,
    # Une seule maintenance à la fois, et peu de tables en parallèle pour ne pas saturer Trino
    max_active_runs=1,
    max_active_tasks=2,
    default_args={
        'owner': 'airflow',
        'retries': 1,
        'retry_delay': timedelta(minutes=10),
    },
    tags=['maintenance', 'iceberg'],
) as dag:

    @task()
    def lister_tables():
        """Toutes les tables Iceberg (hors vues), sous la forme « schema.table »."""
        lignes = _hook().get_records(
            f"SELECT table_schema, table_name FROM {CATALOGUE}.information_schema.tables "
            f"WHERE table_type = 'BASE TABLE' ORDER BY 1, 2"
        )
        tables = [f'{schema}.{table}' for schema, table in lignes if schema not in SCHEMAS_EXCLUS]
        logger.info("%d tables Iceberg à entretenir : %s", len(tables), tables)
        return tables

    @task(map_index_template='{{ table }}')
    def entretenir(table):
        """Les trois opérations de maintenance sur une table, dans l'ordre."""
        schema, nom = table.split('.', 1)
        retention = RETENTION_BRUT if schema.startswith(PREFIXE_BRUT) else RETENTION_AUTRES
        cible = f'{CATALOGUE}."{schema}"."{nom}"'
        hook = _hook()
        for sql in (
            f"ALTER TABLE {cible} EXECUTE optimize(file_size_threshold => '{TAILLE_FICHIER_CIBLE}')",
            f"ALTER TABLE {cible} EXECUTE expire_snapshots(retention_threshold => '{retention}')",
            f"ALTER TABLE {cible} EXECUTE remove_orphan_files(retention_threshold => '{retention}')",
        ):
            logger.info(sql)
            hook.run(sql)

    # Une tâche par table (tâches dynamiques) : l'échec d'une table n'empêche pas les autres
    entretenir.expand(table=lister_tables())
