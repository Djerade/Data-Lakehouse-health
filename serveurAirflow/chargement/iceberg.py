"""Chargement des données brutes dans Iceberg : la couche brute du data lake.

Chaque source a son namespace (raw_dhis2, raw_openmrs...) et chaque famille sa table
(raw_dhis2.analytics, raw_dhis2.metadonnees...). Toutes les tables brutes ont le même schéma :
un enregistrement JSON par ligne, accompagné de colonnes de traçabilité.

Le JSON est gardé tel quel : un changement côté source ne casse pas le chargement.
Le décodage des champs se fait ensuite dans dbt (json_extract_scalar avec Trino).

Le chargement est idempotent : relancer un run remplace ses lignes au lieu de les dupliquer.
Le module ne dépend pas d'Airflow.
"""
from __future__ import annotations

import json
import logging
from collections.abc import Iterator, Mapping
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog, load_catalog
from pyiceberg.expressions import EqualTo
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.types import NestedField, StringType, TimestamptzType

logger = logging.getLogger(__name__)

PREFIXE_NAMESPACE = "raw_"

SCHEMA_BRUT = Schema(
    NestedField(1, "_source", StringType(), required=False, doc="Système source, ex. dhis2"),
    NestedField(2, "_famille", StringType(), required=False, doc="Famille de données, ex. analytics"),
    NestedField(3, "_sous_type", StringType(), required=False, doc="Sous-ensemble, ex. organisationUnits"),
    NestedField(4, "_run_id", StringType(), required=False, doc="Run Airflow qui a chargé la ligne"),
    NestedField(5, "_fichier", StringType(), required=False, doc="Fichier brut d'origine dans le bucket raw"),
    NestedField(6, "_charge_le", TimestamptzType(), required=False, doc="Horodatage du chargement (UTC)"),
    NestedField(7, "donnees", StringType(), required=False, doc="Enregistrement source, en JSON"),
)

SCHEMA_ARROW = pa.schema([
    pa.field("_source", pa.string()),
    pa.field("_famille", pa.string()),
    pa.field("_sous_type", pa.string()),
    pa.field("_run_id", pa.string()),
    pa.field("_fichier", pa.string()),
    pa.field("_charge_le", pa.timestamp("us", tz="UTC")),
    pa.field("donnees", pa.string()),
])


def ouvrir_catalogue(uri: str, s3_endpoint: str, s3_cle: str, s3_secret: str) -> Catalog:
    """Catalogue Iceberg REST, avec les fichiers stockés dans SeaweedFS (API S3)."""
    return load_catalog(
        "data_lake",
        **{
            "type": "rest",
            "uri": uri,
            "s3.endpoint": s3_endpoint,
            "s3.access-key-id": s3_cle,
            "s3.secret-access-key": s3_secret,
            "s3.path-style-access": "true",
            "warehouse": "warehouse",
            "s3.region": "us-east-1",
        },
    )


def charger_brut(
    catalogue: Catalog,
    source: str,
    famille: str,
    donnees: Any,
    *,
    run_id: str,
    fichier: str,
) -> int:
    """Charge un résultat d'extraction dans raw_<source>.<famille> et renvoie le nombre de lignes.

    Les lignes déjà chargées par ce run sont remplacées : une reprise ne crée pas de doublons.
    """
    table = _table_brute(catalogue, source, famille)
    charge_le = datetime.now(timezone.utc)
    lignes = [
        {
            "_source": source,
            "_famille": famille,
            "_sous_type": sous_type,
            "_run_id": run_id,
            "_fichier": fichier,
            "_charge_le": charge_le,
            "donnees": json.dumps(enregistrement, ensure_ascii=False, sort_keys=True),
        }
        for sous_type, enregistrement in en_enregistrements(donnees)
    ]

    filtre_run = EqualTo("_run_id", run_id)
    if lignes:
        table.overwrite(pa.Table.from_pylist(lignes, schema=SCHEMA_ARROW), overwrite_filter=filtre_run)
    else:
        table.delete(filtre_run)

    logger.info("Iceberg %s : %d lignes chargées (run %s)", ".".join(table.name()), len(lignes), run_id)
    return len(lignes)


def en_enregistrements(donnees: Any) -> Iterator[tuple[str | None, Any]]:
    """Découpe un résultat d'extraction en enregistrements (sous_type, enregistrement).

    - liste                   : un enregistrement par élément, sans sous-type ;
    - dictionnaire de listes  : un enregistrement par élément, la clé devient le sous-type
                                (ex. métadonnées : organisationUnits, dataElements...) ;
    - dictionnaire de valeurs : un enregistrement {"cle", "valeur"} par entrée
                                (ex. analytics : les libellés dans "noms").
    """
    if isinstance(donnees, list):
        for element in donnees:
            yield None, element
    elif isinstance(donnees, Mapping):
        for sous_type, valeur in donnees.items():
            if isinstance(valeur, list):
                for element in valeur:
                    yield sous_type, element
            elif isinstance(valeur, Mapping):
                for cle, contenu in valeur.items():
                    yield sous_type, {"cle": cle, "valeur": contenu}
            else:
                yield sous_type, valeur
    else:
        raise TypeError(f"Format d'extraction non pris en charge : {type(donnees).__name__}")


def _table_brute(catalogue: Catalog, source: str, famille: str) -> Table:
    namespace = f"{PREFIXE_NAMESPACE}{source}"
    catalogue.create_namespace_if_not_exists(namespace)
    return catalogue.create_table_if_not_exists((namespace, famille), schema=SCHEMA_BRUT)
