"""Copie des marts dbt (tables Iceberg) dans ClickHouse, pour les tableaux de bord.

Iceberg reste la référence ; ClickHouse en garde une copie MergeTree, rapide et indépendante
du data lake. Chaque mart est reconstruit en entier à chaque run, puis échangé d'un coup
(EXCHANGE TABLES) : les lecteurs voient l'ancienne version jusqu'au bout, jamais une table vide,
et une colonne ajoutée dans dbt est reprise automatiquement.

Marts copiés : modèles des schémas marts_* matérialisés en table, lus dans manifest.json
(publié par la tâche documentation_dbt). Les marts tagués « nominatif » (clinique, rh) ne sont
copiés que si la variable « clickhouse_copier_nominatif » vaut true : posez d'abord leurs droits
par ligne dans ClickHouse.

Clé de tri facultative, par modèle, dans le .yml dbt (par défaut : aucune, ORDER BY tuple()) :
    config:
      meta:
        clickhouse: {order_by: "(uid_dhis2, date_resultat)"}
"""
import json
import logging

import requests
from airflow.sdk import Variable

from outils_airflow.connexions import connexion_source
from outils_airflow.documentation_dbt import DOSSIER_DOCS

logger = logging.getLogger(__name__)

BASE_LAKE = 'lake'        # base DataLakeCatalog de ClickHouse (catalogue Lakekeeper)
BASE_CIBLE = 'entrepot'   # base des copies, lue par Superset et CH-UI


class ClickHouse:
    """Client minimal de l'interface HTTP de ClickHouse."""

    def __init__(self, conn):
        self.url = f'http://{conn.host}:{conn.port or 8123}/'
        self.session = requests.Session()
        self.session.auth = (conn.login or 'default', conn.password or '')

    def executer(self, sql):
        reponse = self.session.post(self.url, data=sql.encode('utf-8'), timeout=1800)
        if not reponse.ok:
            raise RuntimeError(f'ClickHouse {reponse.status_code} : {reponse.text.strip()[:500]}')
        return reponse.text.strip()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.session.close()


def client_clickhouse():
    """Connexion « clickhouse » (Host, Port HTTP, Login, Password) ; absente : tâche ignorée."""
    return ClickHouse(connexion_source('clickhouse'))


def marts_a_copier(inclure_nominatif):
    """Renvoie [(schéma, table, clé de tri)] des marts du manifest, et la liste des marts nominatifs écartés."""
    manifest = json.loads((DOSSIER_DOCS / 'manifest.json').read_text(encoding='utf-8'))
    marts, ecartes = [], []
    for noeud in manifest['nodes'].values():
        if noeud['resource_type'] != 'model' or not noeud['schema'].startswith('marts_'):
            continue
        if noeud['config'].get('materialized') not in ('table', 'incremental'):
            continue
        table = noeud.get('alias') or noeud['name']
        if 'nominatif' in noeud['tags'] and not inclure_nominatif:
            ecartes.append(table)
            continue
        meta = (noeud.get('meta') or noeud['config'].get('meta') or {}).get('clickhouse', {})
        marts.append((noeud['schema'], table, meta.get('order_by', 'tuple()')))
    return sorted(marts), sorted(ecartes)


def copier_mart(ch, schema, table, order_by):
    """Reconstruit entrepot.<table> depuis lake.`<schéma>.<table>` ; renvoie le nombre de lignes."""
    source = f'{BASE_LAKE}.`{schema}.{table}`'
    cible = f'{BASE_CIBLE}.`{table}`'
    nouvelle = f'{BASE_CIBLE}.`{table}__nouveau`'
    ch.executer(f'DROP TABLE IF EXISTS {nouvelle} SYNC')
    # Les colonnes venant d'Iceberg sont Nullable : allow_nullable_key permet de les mettre dans la clé
    ch.executer(
        f'CREATE TABLE {nouvelle} ENGINE = MergeTree ORDER BY {order_by} '
        f'SETTINGS allow_nullable_key = 1 AS SELECT * FROM {source}'
    )
    ch.executer(f'CREATE TABLE IF NOT EXISTS {cible} AS {nouvelle}')  # premier run : table vide à échanger
    ch.executer(f'EXCHANGE TABLES {nouvelle} AND {cible}')
    ch.executer(f'DROP TABLE {nouvelle} SYNC')
    return int(ch.executer(f'SELECT count() FROM {cible}'))


def copier_marts():
    """Copie tous les marts ; un mart en échec n'empêche pas les autres, mais fait échouer la tâche à la fin."""
    inclure_nominatif = Variable.get('clickhouse_copier_nominatif', default='false').lower() == 'true'
    with client_clickhouse() as ch:
        marts, ecartes = marts_a_copier(inclure_nominatif)
        if ecartes:
            logger.info('Marts nominatifs non copiés (variable clickhouse_copier_nominatif) : %s', ', '.join(ecartes))
        ch.executer(f'CREATE DATABASE IF NOT EXISTS {BASE_CIBLE}')
        copies, echecs = {}, {}
        for schema, table, order_by in marts:
            try:
                copies[table] = copier_mart(ch, schema, table, order_by)
                logger.info('%s.%s -> %s.%s : %d lignes', schema, table, BASE_CIBLE, table, copies[table])
            except Exception as erreur:  # noqa: BLE001 — on continue avec les autres marts
                logger.error('Copie de %s.%s en échec : %s', schema, table, erreur)
                echecs[table] = str(erreur)
    if echecs:
        raise RuntimeError(f"{len(echecs)} mart(s) non copié(s) dans ClickHouse : {', '.join(echecs)}")
    return {'copies': copies, 'nominatifs_ecartes': ecartes}
