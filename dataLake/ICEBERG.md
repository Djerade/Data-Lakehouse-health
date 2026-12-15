# Apache Iceberg : documentation générale

Ce document explique ce qu'est Apache Iceberg, comment il fonctionne et comment l'utiliser dans ce projet. Les exemples utilisent les tables de santé fictives du schéma `iceberg.sante`.

Pour présenter Iceberg en direct, utilisez le guide de démonstration : [DEMONSTRATION_ICEBERG.md](DEMONSTRATION_ICEBERG.md).

**Environnement de référence :** Trino 484, catalogue REST **Lakekeeper v0.15.1** avec sa base **PostgreSQL 17**, SeaweedFS 4.52 (API S3), tables au format Iceberg v2.

> **Mise à jour du 19/11/2026.** Le catalogue de test `apache/iceberg-rest-fixture` (base SQLite) a été remplacé par **Lakekeeper + PostgreSQL**. Les 7 tables existantes ont été réenregistrées sans copier de données : voir [Migration depuis iceberg-rest-fixture](#migration-depuis-iceberg-rest-fixture).

**Sommaire**

1. [En bref](#1-en-bref)
2. [Pourquoi Iceberg existe](#2-pourquoi-iceberg-existe)
3. [Architecture d&#39;une table](#3-architecture-dune-table)
4. [Le catalogue](#4-le-catalogue)
5. [Déroulement d&#39;une écriture et d&#39;une lecture](#5-déroulement-dune-écriture-et-dune-lecture)
6. [Fonctionnalités principales](#6-fonctionnalités-principales)
7. [Installation dans ce projet](#7-installation-dans-ce-projet)
8. [Utiliser Iceberg avec Trino](#8-utiliser-iceberg-avec-trino)
9. [Inspecter une table](#9-inspecter-une-table)
10. [Maintenance](#10-maintenance)
11. [Bonnes pratiques](#11-bonnes-pratiques)
12. [Comparaison avec d&#39;autres solutions](#12-comparaison-avec-dautres-solutions)
13. [Passage en production](#13-passage-en-production)
14. [Dépannage](#14-dépannage)
15. [Glossaire](#15-glossaire)
16. [Références](#16-références)

---

## 1. En bref

Apache Iceberg est un **format de table ouvert** pour les données analytiques stockées sur un stockage objet (S3, SeaweedFS, MinIO, GCS, Azure) ou sur HDFS.

Un dossier de fichiers Parquet n'est qu'un ensemble de fichiers. Iceberg y ajoute une couche de métadonnées qui permet de le manipuler comme une vraie table SQL, avec des transactions, des modifications de schéma et un historique des versions.

**Ce qu'Iceberg n'est pas :**

| Iceberg n'est pas...           | Ce rôle est tenu par...                                     | Dans ce projet    |
| ------------------------------ | ------------------------------------------------------------ | ----------------- |
| un moteur de calcul            | un moteur SQL                                                | Trino             |
| un serveur de base de données | aucun : Iceberg est une spécification et des bibliothèques | -                 |
| un système de stockage        | un stockage objet                                            | SeaweedFS         |
| un format de fichier           | un format de fichier en colonnes                             | Parquet           |
| une interface graphique        | un outil client                                              | DBeaver, Superset |

Iceberg est donc la couche située entre les fichiers et les moteurs :

```text
  Superset / DBeaver / dbt      utilisent les données
             |
           Trino                exécute le SQL
             |
  Catalogue REST (Lakekeeper)   sait où se trouve la version actuelle de chaque table
             |
    Métadonnées Iceberg         décrivent le schéma, les versions et les fichiers
             |
    Fichiers Parquet            contiennent les données
             |
         SeaweedFS              stocke tous ces fichiers
```

---

## 2. Pourquoi Iceberg existe

Iceberg a été créé chez Netflix pour dépasser les limites des tables Hive, puis confié à la fondation Apache. Dans une table Hive, une table correspond à des dossiers, ce qui pose plusieurs problèmes :

| Problème avec les tables Hive                                          | Réponse d'Iceberg                                                            |
| ----------------------------------------------------------------------- | ----------------------------------------------------------------------------- |
| Lister les dossiers d'un stockage objet est lent                        | La liste des fichiers est dans les métadonnées, sans parcourir les dossiers |
| Un lecteur peut voir une écriture à moitié terminée                 | Chaque validation est atomique : tout ou rien                                 |
| Renommer ou supprimer une colonne peut corrompre les lectures           | Les colonnes sont suivies par un identifiant, pas par leur nom                |
| Changer le partitionnement impose de tout réécrire                    | Le partitionnement peut évoluer sans réécrire les anciennes données       |
| Il faut filtrer sur la colonne de partition, sinon la requête lit tout | Le partitionnement est caché : on filtre sur la colonne d'origine            |
| Pas d'historique                                                        | Chaque modification crée une nouvelle version consultable                    |

---

## 3. Architecture d'une table

Une table Iceberg comporte trois niveaux, plus un pointeur conservé par le catalogue :

```text
CATALOGUE      sante.vaccinations --> pointeur vers le metadata.json actuel
                                       |
---------------------------------------|---------------------------------
MÉTADONNÉES                            v
               metadata.json       schémas, partitions, liste des snapshots
                                       |
                                       v  (un par snapshot)
               manifest list       liste des manifests d'un snapshot
               snap-*.avro             |
                                       v
               manifest            liste de fichiers de données,
               *-m0.avro           avec statistiques par colonne (min, max...)
                                       |
---------------------------------------|---------------------------------
DONNÉES                                v
               fichiers Parquet    les lignes de la table
```

| Élément                          | Format                 | Contenu                                                                                    |
| ---------------------------------- | ---------------------- | ------------------------------------------------------------------------------------------ |
| **Fichier de métadonnées** | JSON                   | Schémas, spécifications de partition, propriétés, liste des snapshots, snapshot actuel |
| **Manifest list**            | Avro                   | Les manifests d'un snapshot, avec un résumé de leurs partitions                          |
| **Manifest**                 | Avro                   | Les fichiers de données, leur partition, leur nombre de lignes et leurs statistiques      |
| **Fichier de données**      | Parquet (ou ORC, Avro) | Les lignes                                                                                 |
| **Fichier de suppression**   | Parquet ou Avro        | Les lignes à ignorer (format v2)                                                          |

Un **snapshot** est l'état complet de la table à un instant donné. Les fichiers existants ne sont pas modifiés : une écriture ajoute de nouveaux fichiers, puis un nouveau snapshot. C'est ce qui rend possibles les lectures cohérentes et le retour dans le temps.

### Exemple réel : `iceberg.sante.vaccinations`

```text
warehouse/sante/vaccinations-6061746192f440c496744549d9d7650a/
├── data/
│   ├── date_vaccination_month=2025-01/
│   ├── date_vaccination_month=2025-02/
│   └── ...                                   (un dossier par mois)
└── metadata/
    ├── 00000-dde6ccaa-....metadata.json      fichier de métadonnées
    ├── snap-6971167089920209973-1-....avro   manifest list
    ├── 39a65103-...-m0.avro                  manifest
    └── 20261105_121522_....stats             statistiques
```

Le suffixe après `vaccinations-` est un identifiant généré à la création de la table : ne vous fiez pas au nom du dossier pour retrouver une table.

### Versions du format

| Version      | Apport principal                                                                                                                         |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------- |
| **v1** | Tables analytiques avec fichiers immuables                                                                                               |
| **v2** | Suppressions et mises à jour au niveau de la ligne, grâce aux fichiers de suppression                                                  |
| **v3** | Nouveaux types (`variant`, géospatial, `timestamp` en nanosecondes), valeurs par défaut, vecteurs de suppression, suivi des lignes |

Les tables de ce projet sont en **v2**. Avant de passer en v3, vérifiez que tous vos moteurs prennent en charge les fonctionnalités voulues.

---

## 4. Le catalogue

Le catalogue fait correspondre le **nom d'une table** à l'emplacement de son **fichier de métadonnées actuel**. Remplacer ce pointeur est l'opération atomique qui valide une écriture.

Il contient donc peu d'informations, mais il est indispensable : **sans lui, les moteurs ne savent plus quelle version de chaque table est la bonne**, même si tous les fichiers sont encore dans SeaweedFS.

| Catalogue                                    | Usage typique                                                                                           |
| -------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| **REST**                               | Standard ouvert, indépendant du moteur (utilisé ici)                                                  |
| **Hive Metastore**                     | Environnements Hadoop existants                                                                         |
| **AWS Glue**                           | Infrastructures AWS                                                                                     |
| **JDBC**                               | Pointeurs stockés dans une base SQL                                                                    |
| **Nessie**                             | Branches et versions au niveau du catalogue, façon Git                                                 |
| **Polaris, Lakekeeper, Unity Catalog** | Serveurs de catalogue avec gestion des accès, compatibles REST (**Lakekeeper est utilisé ici**) |

### Lakekeeper, le catalogue de ce projet

[Lakekeeper](https://docs.lakekeeper.io/) est un serveur de catalogue Iceberg REST open source (Apache 2.0). Il conserve ses pointeurs dans **PostgreSQL**. Il joue quatre rôles :

| Rôle                            | Ce que cela signifie                                                                                                                                                 |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Annuaire**               | Il associe chaque nom de table (`sante.vaccinations`) à son fichier de métadonnées actuel                                                                       |
| **Arbitre des écritures** | Il remplace le pointeur de façon atomique : si deux écrivains valident en même temps, un seul réussit                                                            |
| **Point d'accès commun**  | Trino, PyIceberg (Airflow) et ClickHouse utilisent la même API REST et voient donc les mêmes tables                                                                |
| **Gardien des accès**     | Il peut authentifier les clients (OIDC) et vérifier leurs droits (OpenFGA). Ce n'est **pas encore activé** ici (voir [section 13](#13-passage-en-production)) |

Lakekeeper ne stocke pas les données et ne les voit pas passer. Les moteurs lisent et écrivent les fichiers directement dans SeaweedFS.

Les tables sont rangées dans un **warehouse** : un espace nommé, associé à un emplacement de stockage. Ici, le warehouse s'appelle `warehouse` et pointe vers `s3://warehouse/`. Les clients le désignent **par son nom** (`warehouse`), pas par son adresse S3.

Attention à ne pas confondre `iceberg` et `sante` dans `iceberg.sante.vaccinations` :

- `iceberg` est le **catalogue Trino**, défini par le fichier `trino/catalog/iceberg.properties`.
- `sante` est le **schéma**, appelé *namespace* dans Iceberg.
- `vaccinations` est la **table**.

---

## 5. Déroulement d'une écriture et d'une lecture

### Écriture

1. Le moteur écrit les nouveaux fichiers Parquet.
2. Il écrit les manifests et la manifest list correspondants.
3. Il écrit un nouveau fichier de métadonnées contenant le nouveau snapshot.
4. Il demande au catalogue de remplacer l'ancien pointeur par le nouveau.

Tant que l'étape 4 n'a pas eu lieu, personne ne voit les nouvelles données. Si elle échoue, les données visibles restent intactes ; il peut seulement rester des fichiers orphelins, à nettoyer plus tard ([section 10](#10-maintenance)).

**Écritures simultanées.** Iceberg utilise un contrôle de concurrence *optimiste* : à l'étape 4, si un autre écrivain a validé entre-temps, le moteur vérifie s'il y a un vrai conflit, puis réessaie ou échoue. Il n'y a pas de verrou pendant l'écriture.

### Lecture

1. Le moteur demande au catalogue le fichier de métadonnées actuel.
2. Il prend le snapshot voulu et lit sa manifest list.
3. Il écarte les manifests dont les partitions ne correspondent pas au filtre.
4. Il écarte les fichiers grâce aux statistiques min/max des manifests.
5. Il ne lit que les fichiers restants.

Les étapes 3 et 4 évitent de lire des données inutiles et de lister les dossiers du stockage.

---

## 6. Fonctionnalités principales

### Transactions ACID

Chaque validation est atomique, et un lecteur travaille sur un snapshot stable du début à la fin de sa requête : il ne voit jamais d'écriture partielle.

### Évolution du schéma

Ajouter, supprimer, renommer ou réordonner des colonnes ne réécrit pas les données. Chaque colonne a un identifiant interne stable : renommer `statut` ne change donc pas la colonne lue dans les anciens fichiers. On peut aussi élargir certains types, par exemple de `integer` à `bigint`.

### Partitionnement caché

On déclare une **transformation** sur une colonne, et Iceberg calcule et suit lui-même la valeur de partition. La table `vaccinations` est partitionnée par `month(date_vaccination)`, et un simple filtre sur la date suffit :

```sql
SELECT count(*)
FROM iceberg.sante.vaccinations
WHERE date_vaccination BETWEEN DATE '2025-03-01' AND DATE '2025-03-31';
```

| Transformation (syntaxe Trino)                             | Effet                                      | Usage typique                       |
| ---------------------------------------------------------- | ------------------------------------------ | ----------------------------------- |
| `col`                                                    | valeur exacte                              | peu de valeurs distinctes (région) |
| `year(col)`, `month(col)`, `day(col)`, `hour(col)` | découpage temporel                        | dates et horodatages                |
| `bucket(col, 16)`                                        | répartition par hachage en N groupes      | identifiants                        |
| `truncate(col, 4)`                                       | préfixe d'un texte ou arrondi d'un nombre | codes, préfixes                    |

### Évolution du partitionnement

On peut changer le partitionnement sans réécrire l'existant. Les anciens fichiers gardent l'ancienne organisation, les nouveaux adoptent la nouvelle, et le moteur gère les deux.

### Retour dans le temps et retour arrière

Tant qu'un snapshot n'a pas été expiré, on peut l'interroger ou y revenir. Consulter une ancienne version ne change rien, alors que le retour arrière modifie la version actuelle de la table.

### Suppressions et mises à jour

Deux stratégies existent en format v2 :

| Stratégie              | Principe                                                  | Écriture  | Lecture                                         |
| ----------------------- | --------------------------------------------------------- | ---------- | ----------------------------------------------- |
| **Copy-on-write** | réécrit les fichiers concernés                         | plus lente | rapide                                          |
| **Merge-on-read** | écrit un fichier de suppression, appliqué à la lecture | rapide     | ralentit tant que la table n'est pas compactée |

Trino utilise le merge-on-read. Après beaucoup de `UPDATE`, `DELETE` ou `MERGE`, il faut donc compacter la table ([section 10](#10-maintenance)).

### Branches et tags

Un snapshot peut recevoir un nom : un **tag** fixe une version (par exemple `fin_2025`), et une **branche** permet de faire évoluer une version en parallèle de `main`. Ces références sont visibles dans la table `$refs`. Leur prise en charge varie selon les moteurs : consultez la documentation de votre version avant de vous en servir.

### Ouverture

Le format est ouvert et plusieurs moteurs peuvent lire la même table, par exemple Trino, Spark, Flink, DuckDB, Dremio ou Snowflake. Le niveau de prise en charge varie selon le moteur et la version du format.

---

## 7. Installation dans ce projet

Trino tourne dans une pile séparée de celle du data lake, et passe donc par les ports publiés sur la machine :

```text
  Pile trino/                               Pile dataLake/
 +----------------+  REST :8181/catalog    +------------+     +---------------+
 |     Trino      | ---------------------> | lakekeeper | --> | lakekeeper-db |
 |  (hôte :8084)  |                        +------------+     |  PostgreSQL   |
 |                |                              |            +---------------+
 |                |                              | S3 interne : seaweedfs:8333
 |                |  S3 :9010                    v
 |                | ---------------------> +------------+
 +----------------+                        | SeaweedFS  |
                                           +------------+
```

Trino demande à Lakekeeper **où** se trouve une table, puis lit et écrit **lui-même** les fichiers dans SeaweedFS. Lakekeeper accède aussi à SeaweedFS, pour lire les métadonnées et vérifier le stockage.

| Service                | Rôle                                                                                 | Depuis la machine              | Depuis un autre conteneur                                                   |
| ---------------------- | ------------------------------------------------------------------------------------- | ------------------------------ | --------------------------------------------------------------------------- |
| `seaweedfs`          | API S3                                                                                | `localhost:9010`             | `host.docker.internal:9010` (pile dataLake : `seaweedfs:8333`)          |
| `seaweedfs`          | Navigateur de fichiers, sans authentification                                         | http://localhost:9011/buckets/ | -                                                                           |
| `create-buckets`     | Crée les buckets `warehouse` et `raw`, puis s'arrête                            | -                              | -                                                                           |
| `lakekeeper-db`      | Base PostgreSQL du catalogue                                                          | non publiée                   | `lakekeeper-db:5432` (pile dataLake)                                      |
| `lakekeeper-migrate` | Crée ou met à jour le schéma de la base, puis s'arrête                            | -                              | -                                                                           |
| `lakekeeper`         | Catalogue Iceberg REST                                                                | http://localhost:8181/catalog  | `host.docker.internal:8181/catalog` (pile dataLake : `lakekeeper:8181`) |
| `lakekeeper`         | Interface web (warehouses, namespaces, tables)                                        | http://localhost:8181/ui       | -                                                                           |
| `lakekeeper-init`    | Initialise Lakekeeper et crée le warehouse `warehouse`, puis s'arrête (rejouable) | -                              | -                                                                           |
| `trino`              | Moteur SQL                                                                            | `localhost:8084`             | `host.docker.internal:8084`                                               |

Les identifiants S3 de SeaweedFS sont dans [seaweedfs/s3.json](seaweedfs/s3.json).

**Les secrets de Lakekeeper** sont dans `dataLake/.env`, qui ne doit pas être versionné. Le Compose refuse de démarrer si l'une des variables manque :

| Variable                      | Rôle                                                                                                                                     |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `LAKEKEEPER_PG_PASSWORD`    | Mot de passe de la base PostgreSQL                                                                                                        |
| `LAKEKEEPER_ENCRYPTION_KEY` | Chiffre les identifiants S3 stockés dans la base. **À sauvegarder hors de la machine** : sans elle, le catalogue est inutilisable |

**Configuration de Trino** ([../trino/catalog/iceberg.properties](../trino/catalog/iceberg.properties)) :

```properties
iceberg.catalog.type=rest
iceberg.rest-catalog.uri=http://host.docker.internal:8181/catalog
iceberg.rest-catalog.warehouse=warehouse          # le NOM du warehouse, pas s3://warehouse/
iceberg.register-table-procedure.enabled=true     # autorise system.register_table
```

**Configuration de PyIceberg** (Airflow) : `uri` = `http://host.docker.internal:8181/catalog` et `warehouse` = `warehouse`.

**La persistance repose sur deux volumes :**

| Volume             | Contenu                           | Si on le perd                                                                    |
| ------------------ | --------------------------------- | -------------------------------------------------------------------------------- |
| `seaweedfs-data` | Fichiers Parquet et métadonnées | Les données disparaissent                                                       |
| `lakekeeper-pg`  | Base PostgreSQL du catalogue      | Le catalogue ne connaît plus les tables, alors que les fichiers existent encore |

Ces deux volumes forment un tout : sauvegardez-les et restaurez-les **ensemble**, avec la clé `LAKEKEEPER_ENCRYPTION_KEY`.

```bash
# Sauvegarde de la base du catalogue
docker exec lakekeeper-db pg_dump -U lakekeeper -Fc lakekeeper > lakekeeper_$(date +%F).dump
```

Le volume `iceberg-data` (ancien catalogue SQLite) et le volume `datalake_minio-data` (ancien stockage MinIO) ne sont plus utilisés. Ils sont conservés temporairement comme sauvegarde de l'état d'avant migration.

### Commandes courantes

Depuis le dossier `dataLake/` :

```bash
docker compose up -d                 # démarrer
docker compose ps                    # voir l'état (lakekeeper et lakekeeper-db doivent être « healthy »)
docker compose logs -f lakekeeper    # suivre les journaux du catalogue
docker compose logs lakekeeper-init  # doit finir par « warehouse prêt »
docker compose stop                  # arrêter en gardant les données
```

> **Attention :** `docker compose down -v` supprime les volumes, donc **toutes les données et le catalogue**.

### Migration depuis iceberg-rest-fixture

Le 19/11/2026, le catalogue de test a été remplacé par Lakekeeper. Les étapes, pour mémoire ou pour refaire l'opération ailleurs :

1. **Vérifier que les fichiers sont dans le stockage.** Chaque table doit s'ouvrir dans l'ancien catalogue. Une erreur `Location does not exist: .../metadata.json` signifie que les fichiers manquent dans SeaweedFS : il fallait alors finir la copie depuis l'ancien MinIO (`mc mirror`).
2. **Relever le pointeur de chaque table** dans l'ancien catalogue (la table `iceberg_tables` de la base SQLite, colonne `metadata_location`).
3. **Démarrer Lakekeeper** et créer le warehouse `warehouse` sur `s3://warehouse/`, sans préfixe, pour que les dossiers existants soient dans son périmètre.
4. **Réenregistrer chaque table depuis Trino**, sans copier de données :

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.sante;
CALL iceberg.system.register_table(
    schema_name        => 'sante',
    table_name         => 'vaccinations',
    table_location     => 's3://warehouse/sante/vaccinations-6061746192f440c496744549d9d7650a',
    metadata_file_name => '00003-650795d3-cbb9-48e6-ac7d-e18f977baab1.metadata.json');
```

Le fichier [enregistrer_tables.sql](enregistrer_tables.sql) contient les instructions générées pour les 7 tables. L'historique des snapshots est conservé : `$snapshots` et le retour dans le temps fonctionnent comme avant.

---

## 8. Utiliser Iceberg avec Trino

Pour ouvrir le client SQL :

```bash
docker exec -it trino trino
```

> **État des vérifications.** Sur les tables réelles, les requêtes de lecture de cette section ont été exécutées, et `UPDATE`, `DELETE`, `MERGE` et `rollback_to_snapshot` ont été validés avec `EXPLAIN`, sans modifier de données. Les commandes `CREATE`, `INSERT`, `ALTER TABLE` et `DROP` n'ont **pas** été exécutées pour ce document : essayez-les d'abord sur une table de test. Les exemples ci-dessous qui écrivent utilisent le schéma `iceberg.test`.

### Explorer

```sql
SHOW SCHEMAS FROM iceberg;
SHOW TABLES FROM iceberg.sante;
DESCRIBE iceberg.sante.vaccinations;
SHOW CREATE TABLE iceberg.sante.vaccinations;
SELECT * FROM iceberg.sante.vaccinations LIMIT 10;
```

### Créer un schéma et une table

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.test;

CREATE TABLE iceberg.test.rendez_vous (
    rdv_id           bigint,
    patient_id       integer,
    date_rdv         date,
    etablissement_id integer,
    statut           varchar
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['month(date_rdv)']
);
```

### Créer une table à partir d'une requête

```sql
CREATE TABLE iceberg.test.vaccinations_2025_t1
WITH (format = 'PARQUET', partitioning = ARRAY['month(date_vaccination)']) AS
SELECT *
FROM iceberg.sante.vaccinations
WHERE date_vaccination < DATE '2025-04-01';
```

Trino pouvant interroger plusieurs catalogues, la requête source peut aussi venir d'ailleurs, par exemple de `clickhouse.sante.consultations`.

### Modifier les données

```sql
INSERT INTO iceberg.test.rendez_vous
VALUES (1, 42, DATE '2025-06-15', 7, 'Prévu');

UPDATE iceberg.test.rendez_vous
SET statut = 'Honoré'
WHERE rdv_id = 1;

DELETE FROM iceberg.test.rendez_vous
WHERE rdv_id = 1;
```

`MERGE` insère ou met à jour en une seule opération. C'est le cas classique du chargement incrémental :

```sql
MERGE INTO iceberg.test.rendez_vous AS cible
USING (
    SELECT
        CAST(1 AS bigint)  AS rdv_id,
        42                 AS patient_id,
        DATE '2025-06-15'  AS date_rdv,
        7                  AS etablissement_id,
        'Annulé'           AS statut
) AS source
ON cible.rdv_id = source.rdv_id
WHEN MATCHED THEN
    UPDATE SET statut = source.statut
WHEN NOT MATCHED THEN
    INSERT (rdv_id, patient_id, date_rdv, etablissement_id, statut)
    VALUES (source.rdv_id, source.patient_id, source.date_rdv, source.etablissement_id, source.statut);
```

### Faire évoluer le schéma et le partitionnement

```sql
ALTER TABLE iceberg.test.rendez_vous ADD COLUMN motif varchar;
ALTER TABLE iceberg.test.rendez_vous RENAME COLUMN motif TO motif_rdv;
ALTER TABLE iceberg.test.rendez_vous DROP COLUMN motif_rdv;
ALTER TABLE iceberg.test.rendez_vous ALTER COLUMN patient_id SET DATA TYPE bigint;

-- S'applique uniquement aux nouvelles données
ALTER TABLE iceberg.test.rendez_vous
SET PROPERTIES partitioning = ARRAY['day(date_rdv)'];
```

### Revenir dans le temps

```sql
-- Lister les versions
SELECT committed_at, snapshot_id, operation
FROM iceberg.sante."vaccinations$snapshots"
ORDER BY committed_at;

-- Lire une version précise
SELECT count(*) FROM iceberg.sante.vaccinations
FOR VERSION AS OF 6971167089920209973;

-- Lire la table telle qu'elle était à une date
SELECT count(*) FROM iceberg.sante.vaccinations
FOR TIMESTAMP AS OF TIMESTAMP '2026-11-05 13:00:00 UTC';
```

Pour remettre une table dans un état antérieur :

```sql
ALTER TABLE iceberg.test.rendez_vous
EXECUTE rollback_to_snapshot(<snapshot_id>);
```

### Supprimer

```sql
DROP TABLE iceberg.test.rendez_vous;
DROP SCHEMA iceberg.test;    -- le schéma doit être vide
```

---

## 9. Inspecter une table

### Avec Trino

Iceberg expose des tables de métadonnées. Le nom doit être écrit entre guillemets à cause du `$` :

```sql
SELECT * FROM iceberg.sante."vaccinations$snapshots";
```

| Table                              | Ce qu'elle montre                                          |
| ---------------------------------- | ---------------------------------------------------------- |
| `$snapshots`                     | Les snapshots et l'opération qui les a créés            |
| `$history`                       | L'historique de la version actuelle                        |
| `$metadata_log_entries`          | Les fichiers de métadonnées successifs                   |
| `$files`                         | Les fichiers actuels, leur taille et leur nombre de lignes |
| `$partitions`                    | Les partitions, leur nombre de lignes et de fichiers       |
| `$manifests`, `$all_manifests` | Les manifests du snapshot actuel, ou de tous les snapshots |
| `$entries`, `$all_entries`     | Les entrées des manifests                                 |
| `$refs`                          | Les branches et les tags                                   |
| `$properties`                    | Les propriétés de la table                               |

La colonne cachée `"$path"` indique le fichier d'où vient chaque ligne :

```sql
SELECT "$path", count(*)
FROM iceberg.sante.vaccinations
GROUP BY 1;
```

**Requêtes de diagnostic utiles**

```sql
-- Trop de petits fichiers ?
SELECT count(*) AS nb_fichiers,
       round(avg(file_size_in_bytes) / 1024.0 / 1024.0, 2) AS taille_moyenne_mo
FROM iceberg.sante."vaccinations$files";

-- Combien de fichiers de suppression ? (content : 0 = données, 1 et 2 = suppressions)
SELECT content, count(*) AS nb_fichiers, sum(record_count) AS nb_lignes
FROM iceberg.sante."vaccinations$files"
GROUP BY content;
```

Dans `$partitions`, la valeur `{date_vaccination_month=660}` compte les mois écoulés depuis janvier 1970 : 660 correspond à janvier 2025.

### Avec une interface graphique

Iceberg n'a pas d'interface propre. Avec **DBeaver**, créez une connexion de type Trino :

| Champ            | Valeur                        |
| ---------------- | ----------------------------- |
| Hôte / port     | `localhost` / `8084`      |
| Base de données | `iceberg`                   |
| Utilisateur      | au choix, par exemple `dbt` |
| Mot de passe     | vide                          |

L'interface web de Trino (http://localhost:8084) montre les requêtes exécutées, mais pas les tables. **Superset** peut se connecter à Trino pour créer des graphiques.

### Avec le navigateur de fichiers SeaweedFS

Sur http://localhost:9011/buckets/, ouvrez `warehouse`, puis `sante`, puis le dossier de la table. Vous y voyez les fichiers mais pas les lignes, car Parquet est un format binaire.

> **À ne jamais faire :** supprimer ou déplacer des fichiers à la main dans SeaweedFS (le navigateur de fichiers le permet, sans demander de mot de passe). Les métadonnées continueraient à les référencer et la table deviendrait illisible. Utilisez `DROP TABLE`, `DELETE` ou les procédures de maintenance.

### Avec l'interface de Lakekeeper

http://localhost:8181/ui affiche le warehouse, ses namespaces, ses tables, leur schéma et leurs snapshots.

### Avec l'API du catalogue

Avec Lakekeeper, les chemins de l'API REST contiennent l'identifiant du warehouse (le *prefix*). On le récupère d'abord à partir du nom du warehouse :

```bash
# Identifiant du warehouse « warehouse »
P=$(curl -s "http://localhost:8181/catalog/v1/config?warehouse=warehouse" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')

curl -s http://localhost:8181/catalog/v1/$P/namespaces
curl -s http://localhost:8181/catalog/v1/$P/namespaces/sante/tables
curl -s http://localhost:8181/catalog/v1/$P/namespaces/sante/tables/vaccinations

# API d'administration de Lakekeeper : liste des warehouses et de leur stockage
curl -s http://localhost:8181/management/v1/warehouse
```

La commande sur `vaccinations` renvoie `metadata-location`, c'est-à-dire le pointeur vers le fichier de métadonnées actuel. Si elle renvoie une erreur `Location does not exist`, le catalogue pointe vers un fichier absent de SeaweedFS.

---

## 10. Maintenance

Comme Iceberg ne modifie pas les fichiers existants, ceux-ci s'accumulent. Sur une table qui reçoit des écritures régulières, la maintenance est indispensable.

| Opération                    | Commande                | Problème traité                               | Effet à connaître                                   |
| ----------------------------- | ----------------------- | ----------------------------------------------- | ----------------------------------------------------- |
| Compaction                    | `optimize`            | Petits fichiers, fichiers de suppression        | Crée un nouveau snapshot                             |
| Réorganisation des manifests | `optimize_manifests`  | Manifests trop nombreux                         | Accélère la préparation des requêtes              |
| Expiration des snapshots      | `expire_snapshots`    | Historique et fichiers qui s'accumulent         | **Empêche ensuite de revenir à ces versions** |
| Fichiers orphelins            | `remove_orphan_files` | Fichiers laissés par des écritures échouées | Supprime des fichiers du stockage                     |

```sql
-- 1. Compacter les fichiers de moins de 128 Mo, sur une période donnée
ALTER TABLE iceberg.sante.vaccinations
EXECUTE optimize(file_size_threshold => '128MB')
WHERE date_vaccination >= DATE '2025-12-01';

-- 2. Réorganiser les manifests
ALTER TABLE iceberg.sante.vaccinations EXECUTE optimize_manifests;

-- 3. Expirer les snapshots de plus de 7 jours
ALTER TABLE iceberg.sante.vaccinations
EXECUTE expire_snapshots(retention_threshold => '7d');

-- 4. Supprimer les fichiers orphelins de plus de 7 jours
ALTER TABLE iceberg.sante.vaccinations
EXECUTE remove_orphan_files(retention_threshold => '7d');
```

Ces opérations peuvent être planifiées dans un DAG Airflow, par exemple la compaction chaque jour et le reste chaque semaine.

> **Sécurité :** ne réduisez pas la rétention de `remove_orphan_files` sous quelques jours. Avec un délai trop court, elle risque de supprimer les fichiers d'une écriture encore en cours. Trino refuse par défaut une rétention inférieure à 7 jours.

---

## 11. Bonnes pratiques

**Partitionnement**

- Partitionnez selon les filtres réellement utilisés dans les requêtes, le plus souvent la date.
- Choisissez une granularité qui donne des partitions assez volumineuses : `month` ou `day` plutôt que `hour` si les volumes sont faibles.
- Ne partitionnez pas directement sur une colonne à forte cardinalité comme `patient_id`. Utilisez plutôt `bucket(patient_id, N)`.
- Sur une petite table, l'absence de partition est souvent le meilleur choix.

**Écriture et fichiers**

- Préférez des chargements par lots à de nombreux petits `INSERT` : chaque validation crée au moins un snapshot et de nouveaux fichiers.
- Après beaucoup de `UPDATE`, `DELETE` ou `MERGE`, compactez la table.

**Exploitation**

- Sauvegardez le catalogue et le stockage ensemble.
- Choisissez la durée de conservation des snapshots en fonction du besoin de retour arrière.
- Passez toujours par un moteur ou un catalogue pour modifier une table, jamais par les fichiers.

---

## 12. Comparaison avec d'autres solutions

Ces solutions évoluent vite : ce tableau donne une orientation générale, à vérifier selon les versions utilisées.

|                                  | Iceberg                                                                     | Delta Lake                          | Apache Hudi                                          | Tables Hive                    |
| -------------------------------- | --------------------------------------------------------------------------- | ----------------------------------- | ---------------------------------------------------- | ------------------------------ |
| **Origine**                | Netflix                                                                     | Databricks                          | Uber                                                 | Facebook                       |
| **Point fort**             | Ouverture à plusieurs moteurs, évolution du schéma et du partitionnement | Intégration à Spark et Databricks | Mises à jour fréquentes et ingestion incrémentale | Compatibilité avec l'existant |
| **Transactions ACID**      | Oui                                                                         | Oui                                 | Oui                                                  | Limitées                      |
| **Retour dans le temps**   | Oui                                                                         | Oui                                 | Oui                                                  | Non                            |
| **Partitionnement caché** | Oui                                                                         | Non (colonnes générées)          | Non                                                  | Non                            |

Comparé à **ClickHouse**, Iceberg n'est pas un concurrent direct. ClickHouse est une base de données avec son propre stockage, très rapide pour les tableaux de bord. Iceberg garde les données dans des fichiers ouverts, lisibles par plusieurs moteurs. Beaucoup d'architectures utilisent les deux.

---

## 13. Passage en production

La configuration de ce dossier convient à l'apprentissage, **pas à la production**.

| Élément           | Ici                                                                                                                 | En production                                                                                      | État                                     |
| ------------------- | ------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| Catalogue           | Lakekeeper v0.15.1, une instance                                                                                    | Lakekeeper en plusieurs réplicas (il est sans état)                                              | ✅ fait (une instance)                    |
| Base du catalogue   | PostgreSQL 17 dans un conteneur, sans sauvegarde planifiée                                                         | PostgreSQL sauvegardé (`pg_dump` planifié, ou PITR)                                            | 🟡 base en place, sauvegarde à planifier |
| Accès au catalogue | **Aucune authentification** : tout client qui atteint le port 8181 peut lire, modifier ou supprimer une table | Keycloak (OIDC) pour l'authentification, OpenFGA pour les droits par warehouse, namespace et table | ❌ prochaine étape                       |
| Stockage            | Un seul conteneur SeaweedFS                                                                                         | Service S3 ou cluster SeaweedFS répliqué (plusieurs serveurs de volumes)                         | ❌                                        |
| Identifiants S3     | `lakeadmin` en clair dans les fichiers Compose et Trino                                                           | Gestionnaire de secrets, identifiants distincts par service                                        | ❌                                        |
| Réseau             | HTTP sans chiffrement                                                                                               | TLS                                                                                                | ❌                                        |
| Trino               | Pas d'authentification, un seul nœud                                                                               | Authentification, contrôle d'accès, un coordinateur et plusieurs workers                         | ❌                                        |
| Images              | Versions figées (SeaweedFS `4.52`, Lakekeeper `v0.15.1`)                                                       | Versions figées, mises à jour testées                                                           | ✅                                        |
| Maintenance         | Manuelle                                                                                                            | Planifiée dans Airflow et surveillée                                                             | ❌                                        |

**Pourquoi l'ancien catalogue a été remplacé.** `iceberg-rest-fixture` est l'image que le projet Iceberg utilise pour tester ses clients. Elle n'a ni authentification ni contrôle d'accès. Sa base SQLite n'accepte qu'un écrivain à la fois et ne peut pas être partagée entre plusieurs instances. Lakekeeper apporte une base PostgreSQL (écritures simultanées, sauvegardes à chaud), la possibilité de lancer plusieurs instances, une interface web, et, une fois activées, l'authentification et les permissions.

---

## 14. Dépannage

| Symptôme                                                                                   | Cause probable                                                                                           | Solution                                                                                                                               |
| ------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `Cannot obtain metadata`                                                                  | Trino n'atteint pas le catalogue, souvent à cause de l'IP de la machine utilisée depuis un conteneur   | Utiliser `host.docker.internal` dans `iceberg.properties`, et vérifier que `lakekeeper` tourne (`docker compose ps`)          |
| `A warehouse 's3://warehouse/' does not exist`                                            | Trino donne l'adresse S3 au lieu du nom du warehouse                                                     | `iceberg.rest-catalog.warehouse=warehouse` dans `iceberg.properties`, puis redémarrer Trino                                       |
| `Location does not exist: s3://warehouse/.../metadata.json`                               | Le catalogue pointe vers un fichier absent de SeaweedFS (stockage restauré ou migré sans le catalogue) | Restaurer ou recopier les fichiers manquants. Catalogue et stockage doivent toujours être sauvegardés et restaurés ensemble         |
| `required variable LAKEKEEPER_PG_PASSWORD is missing`                                     | Le fichier `dataLake/.env` est absent ou incomplet                                                     | Créer `.env` avec `LAKEKEEPER_PG_PASSWORD` et `LAKEKEEPER_ENCRYPTION_KEY`                                                       |
| `lakekeeper` ne démarre pas                                                              | La base n'est pas prête, ou la migration du schéma a échoué                                          | `docker compose logs lakekeeper-migrate lakekeeper-db`                                                                               |
| `lakekeeper-init` finit par `ÉCHEC HTTP`                                               | Lakekeeper n'a pas pu écrire dans le bucket `warehouse` lors de la vérification du stockage          | Vérifier SeaweedFS et les identifiants S3 du warehouse, puis `docker compose up lakekeeper-init`                                    |
| `Connection refused` sur `localhost:8080` juste après `docker compose restart trino` | Trino n'a pas fini de redémarrer                                                                        | Attendre que `docker compose ps` affiche `(healthy)`                                                                               |
| `No writable volumes and no free volumes left`                                            | SeaweedFS n'a plus de volume libre (`-volume.max`)                                                     | Augmenter `-volume.max` dans [docker-compose.yml](docker-compose.yml), puis `docker compose up -d`                                  |
| Réponse HTML au lieu de S3, ou erreur de signature                                         | Le service vise le port du navigateur de fichiers (8888 / 9011)                                          | Utiliser l'API S3 : `seaweedfs:8333` dans la pile, `host.docker.internal:9010` depuis Trino et Airflow                             |
| Variable modifiée mais sans effet                                                          | Le conteneur n'a pas été recréé                                                                      | `docker compose up -d` pour recréer le conteneur                                                                                    |
| `Trino server is still initializing`                                                      | Trino démarre                                                                                           | Attendre. Si cela dure, vérifier les redémarrages (ligne suivante)                                                                   |
| Trino redémarre en boucle                                                                  | Manque de mémoire dans la VM Docker                                                                     | `docker inspect -f '{{.RestartCount}} {{.State.OOMKilled}}' trino`, puis limiter la mémoire de Trino et arrêter les piles inutiles |
| Les tables disparaissent après un redémarrage                                             | Le volume `lakekeeper-pg` a été supprimé ou recréé                                                | Vérifier le volume (`docker volume ls`) et restaurer la dernière sauvegarde `pg_dump`                                            |
| `Schema 'xxx' does not exist`                                                             | Schéma pas encore créé                                                                                | `CREATE SCHEMA IF NOT EXISTS iceberg.xxx;`                                                                                           |
| `pull access denied for minio/mc`                                                         | L'image `minio/mc` n'est plus publiée sur Docker Hub                                                  | Utiliser le client `mc` inclus dans l'image `minio/minio` : `docker run --entrypoint sh minio/minio -c 'mc ...'`                 |
| Requêtes de plus en plus lentes                                                            | Petits fichiers ou fichiers de suppression accumulés                                                    | Diagnostiquer avec `$files`, puis lancer `optimize`                                                                                |
| Stockage qui grossit sans arrêt                                                            | Anciens snapshots conservés                                                                             | Lancer `expire_snapshots`, puis `remove_orphan_files`                                                                              |

**Vérification rapide de la chaîne, de bas en haut :**

```bash
# 1. les services tournent (lakekeeper et lakekeeper-db « healthy »)
docker compose ps
# 2. le catalogue répond et connaît le warehouse
curl -s "http://localhost:8181/catalog/v1/config?warehouse=warehouse"
# 3. le catalogue lit les métadonnées dans SeaweedFS (doit afficher un chemin, pas une erreur)
P=$(curl -s "http://localhost:8181/catalog/v1/config?warehouse=warehouse" | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s http://localhost:8181/catalog/v1/$P/namespaces/sante/tables/vaccinations | grep -o '"metadata-location":"[^"]*"'
# 4. Trino voit le catalogue
docker exec trino trino --execute "SHOW SCHEMAS FROM iceberg"
# 5. les données sont lisibles
docker exec trino trino --execute "SELECT count(*) FROM iceberg.sante.vaccinations"
```

Le premier point qui échoue indique où chercher. Le point 3 est le plus important : un catalogue peut répondre et lister ses tables alors que leurs fichiers sont absents du stockage.

---

## 15. Glossaire

| Terme                   | Définition                                                                                                                                         |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| **ACID**          | Garanties d'une transaction : atomicité, cohérence, isolation, durabilité                                                                        |
| **Branche**       | Référence nommée vers une suite de snapshots, modifiable                                                                                         |
| **Catalogue**     | Service qui fait correspondre un nom de table à son fichier de métadonnées actuel                                                                |
| **Compaction**    | Regroupement de petits fichiers en fichiers plus gros                                                                                               |
| **Copy-on-write** | Une modification réécrit les fichiers concernés                                                                                                  |
| **Data lake**     | Stockage de données brutes dans des fichiers                                                                                                       |
| **Lakehouse**     | Data lake doté de fonctions d'entrepôt : transactions, schéma, SQL                                                                               |
| **Lakekeeper**    | Serveur de catalogue Iceberg REST utilisé dans ce projet, adossé à PostgreSQL                                                                    |
| **Manifest**      | Fichier Avro listant des fichiers de données et leurs statistiques                                                                                 |
| **Manifest list** | Fichier Avro listant les manifests d'un snapshot                                                                                                    |
| **Merge-on-read** | Une modification écrit un fichier de suppression, appliqué à la lecture                                                                          |
| **Namespace**     | Équivalent Iceberg d'un schéma                                                                                                                    |
| **Parquet**       | Format de fichier binaire en colonnes                                                                                                               |
| **Partition**     | Groupe de lignes rangées ensemble selon une valeur, pour éviter de tout lire                                                                      |
| **Snapshot**      | État complet d'une table à un instant donné                                                                                                      |
| **Tag**           | Nom fixe donné à un snapshot                                                                                                                      |
| **Time travel**   | Lecture d'une ancienne version d'une table                                                                                                          |
| **Warehouse**     | Espace nommé du catalogue qui regroupe des tables et leur emplacement de stockage. Ici, le warehouse `warehouse` pointe vers `s3://warehouse/` |

---

## 16. Références

- [Documentation Apache Iceberg](https://iceberg.apache.org/docs/latest/)
- [Spécification du format de table](https://iceberg.apache.org/spec/)
- [Connecteur Iceberg de Trino](https://trino.io/docs/current/connector/iceberg.html)
- [Spécification du catalogue REST](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml)
- [Documentation Lakekeeper](https://docs.lakekeeper.io/), dont les pages [Stockage](https://docs.lakekeeper.io/docs/nightly/storage/), [Authentification](https://docs.lakekeeper.io/docs/nightly/authentication/) et [Autorisation OpenFGA](https://docs.lakekeeper.io/docs/nightly/authorization-openfga/)
- [Documentation SeaweedFS](https://github.com/seaweedfs/seaweedfs/wiki), dont la page [Amazon S3 API](https://github.com/seaweedfs/seaweedfs/wiki/Amazon-S3-API)
