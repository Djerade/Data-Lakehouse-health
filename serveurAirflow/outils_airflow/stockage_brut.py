"""Dépôt et lecture des fichiers bruts dans le stockage S3 du data lake (SeaweedFS, bucket raw).

À utiliser uniquement à l'intérieur d'une tâche Airflow : le chemin dépend du run en cours.
"""
import json
import re
from pathlib import Path

from airflow.sdk import get_current_context

from outils_airflow.connexions import client_s3

BUCKET_BRUT = 'raw'
EXTENSION_JSON = '.json'


def deposer_brut(source, famille, donnees):
    """Dépose un résultat JSON : raw/<source>/<famille>/date=.../run=.../<famille>.json

    Le chemin dépend du run : une reprise remplace le fichier au lieu de le dupliquer.
    Renvoie le chemin du fichier déposé.
    """
    cle = _cle_du_run(source, famille, EXTENSION_JSON)
    client_s3().put_object(
        Bucket=BUCKET_BRUT,
        Key=cle,
        Body=json.dumps(donnees, ensure_ascii=False).encode('utf-8'),
        ContentType='application/json',
    )
    return f'{BUCKET_BRUT}/{cle}'


def deposer_fichier_brut(source, famille, chemin_local, nom=None):
    """Dépose un fichier tel quel (NetCDF, GeoTIFF...), avec son extension : raw/<source>/<famille>/.../<famille>.nc

    « nom » remplace le nom du fichier (par défaut la famille) : utile pour déposer plusieurs fichiers
    dans le même run, ex. un GeoTIFF par jour (chirps_2026-10-31.tif).
    """
    chemin_local = Path(chemin_local)
    cle = _cle_du_run(source, famille, chemin_local.suffix, nom=nom)
    client_s3().upload_file(str(chemin_local), BUCKET_BRUT, cle)
    return f'{BUCKET_BRUT}/{cle}'


def noms_fichiers_bruts(source, famille):
    """Noms (sans extension) des fichiers déjà déposés pour une famille, tous runs confondus.

    Sert aux sources de fichiers (CHIRPS, WorldPop) à ne pas retélécharger ce qui est déjà dans le data lake.
    """
    noms = set()
    pages = client_s3().get_paginator('list_objects_v2').paginate(Bucket=BUCKET_BRUT, Prefix=f'{source}/{famille}/')
    for page in pages:
        for objet in page.get('Contents', []):
            noms.add(Path(objet['Key']).stem)
    return noms


def est_json(chemin):
    """Vrai pour un fichier déposé par deposer_brut (chargeable dans Iceberg)."""
    return chemin.endswith(EXTENSION_JSON)


def lire_brut(chemin):
    """Lit un fichier JSON déposé par deposer_brut, ex. 'raw/dhis2/analytics/.../analytics.json'."""
    bucket, cle = chemin.split('/', 1)
    objet = client_s3().get_object(Bucket=bucket, Key=cle)
    return json.loads(objet['Body'].read())


def source_et_famille(chemin):
    """Retrouve la source et la famille dans un chemin raw/<source>/<famille>/..."""
    _, source, famille, *_ = chemin.split('/')
    return source, famille


def _cle_du_run(source, famille, extension, nom=None):
    run = get_current_context()['dag_run']
    date = run.run_after.strftime('%Y-%m-%d')
    run_id = re.sub(r'[^A-Za-z0-9_-]', '_', run.run_id)
    return f'{source}/{famille}/date={date}/run={run_id}/{nom or famille}{extension}'
