# Démonstration Apache Iceberg : le data lake transactionnel

Ce document est le guide complet de la démonstration d'**Apache Iceberg**. Il contient la préparation, le déroulé, toutes les requêtes à lancer, les messages à faire passer et les solutions de repli.

**Le message central.** Un dossier de fichiers Parquet n'est qu'un tas de fichiers. **Iceberg en fait une vraie table** : avec des transactions, un historique des versions, un schéma qui évolue sans tout casser, et un format ouvert que plusieurs moteurs lisent et écrivent en même temps.

**Durée.** Environ 45 minutes, questions comprises. Version courte de 20 minutes : voir le [déroulé](#3-déroulé).

**Données.** Toutes les données sont **fictives** (schéma `iceberg.sante`).

**Règle de sécurité.** Toutes les écritures se font dans un schéma dédié, **`iceberg.demo_iceberg`**, créé pendant la démonstration. Les tables `iceberg.sante.*` ne sont **jamais** modifiées. Ce schéma est distinct de `iceberg.demo`, utilisé par la [démonstration Trino](../trino/DEMONSTRATION.md) : les deux démonstrations ne se gênent pas.

Voir aussi la documentation de référence : [ICEBERG.md](ICEBERG.md).

**Sommaire**

1. [Environnement](#1-environnement)
2. [Préparation, la veille](#2-préparation-la-veille)
3. [Déroulé](#3-déroulé)
4. [Les démonstrations](#4-les-démonstrations)
5. [Conclusion](#5-conclusion)
6. [Plan B](#6-plan-b)
7. [Remise à zéro](#7-remise-à-zéro)
8. [Dépannage](#8-dépannage)

---

## 1. Environnement

### Architecture

```text
   Trino (SQL)      PyIceberg (Python)      ClickHouse (lecture)
        │                   │                        │
        └───────────────────┼────────────────────────┘
                            │  « où est la version actuelle de la table ? »
                            ▼
              Lakekeeper (catalogue Iceberg REST) ──► PostgreSQL (les pointeurs)
                            │
                            │  les moteurs lisent et écrivent directement les fichiers
                            ▼
              SeaweedFS (stockage S3) : fichiers Parquet + métadonnées Iceberg
```

Trois rôles distincts :

| Rôle               | Composant                    | Ce qu'il fait                                                                                    |
| ------------------- | ---------------------------- | ------------------------------------------------------------------------------------------------ |
| **Stockage**  | SeaweedFS                    | Garde les fichiers : données Parquet et métadonnées Iceberg (JSON, Avro)                      |
| **Catalogue** | Lakekeeper                   | Sait quelle est la version actuelle de chaque table, et valide les écritures de façon atomique |
| **Moteurs**   | Trino, PyIceberg, ClickHouse | Lisent et écrivent les tables. Aucun ne « possède » les données                             |

### Services

| Service                             | Adresse                                                | Identifiants                                 |
| ----------------------------------- | ------------------------------------------------------ | -------------------------------------------- |
| Trino : client en ligne de commande | `docker exec -it trino trino`                        | —                                           |
| Trino : interface web               | http://localhost:8084                                  | n'importe quel nom, sans mot de passe        |
| Lakekeeper : interface web          | http://localhost:8181/ui                               | aucun (authentification pas encore activée) |
| Lakekeeper : API REST               | http://localhost:8181/catalog, warehouse `warehouse` | aucun                                        |
| Navigateur de fichiers SeaweedFS    | http://localhost:9011/buckets/warehouse/               | aucun (accès local uniquement)              |
| CH-UI (ClickHouse)                  | http://localhost:3488                                  | `default` / `clickhouse`                 |

### Les données utilisées

| Table                           | Contenu                                                                                                                              |
| ------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| `iceberg.sante.analyses_labo` | 15 000 analyses de laboratoire, partitionnées par mois, 12 fichiers Parquet. Sert aux parties de **lecture**                  |
| `iceberg.sante.vaccinations`  | 15 000 vaccinations, partitionnées par mois. **Copiée** dans `iceberg.demo_iceberg` pour les parties d'**écriture** |

Colonnes de `vaccinations` : `vaccination_id`, `ic`, `date_vaccination`, `etablissement_id`, `vaccin`, `numero_dose`, `statut`.

---

## 2. Préparation, la veille

### 2.1 Démarrer les services

```bash
docker context use desktop-linux
cd ~/Documents/GitHub/ariflow+dbt
(cd dataLake   && docker compose up -d)     # SeaweedFS + Lakekeeper + PostgreSQL
(cd trino      && docker compose up -d)
(cd clickhouse && docker compose up -d)     # pour la partie 10 (facultatif)
docker ps --format '{{.Names}}\t{{.Status}}' | grep -E '^(trino|seaweedfs|lakekeeper|lakekeeper-db|clickhouse)\b'
```

`trino`, `lakekeeper` et `lakekeeper-db` doivent être `(healthy)`.

Télécharge à l'avance l'image Python de la partie 7, pour ne pas dépendre du réseau le jour J :

```bash
docker pull python:3.12-slim
```

### 2.2 Vérifier la chaîne, de bas en haut

```bash
# 1. le catalogue répond et connaît le warehouse
curl -s "http://localhost:8181/catalog/v1/config?warehouse=warehouse" | head -c 120; echo
# 2. le catalogue lit les métadonnées dans SeaweedFS (doit afficher un chemin, pas une erreur)
P=$(curl -s "http://localhost:8181/catalog/v1/config?warehouse=warehouse" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s http://localhost:8181/catalog/v1/$P/namespaces/sante/tables/vaccinations | grep -o '"metadata-location":"[^"]*"'
# 3. Trino lit les données
docker exec trino trino --execute "SELECT count(*) FROM iceberg.sante.vaccinations"   # 15000
```

### 2.3 ClickHouse (partie 10, facultatif)

La base `lake` de ClickHouse doit pointer vers **Lakekeeper**. Si elle pointe encore vers l'ancien catalogue `iceberg-rest`, recrée-la dans CH-UI :

```sql
SET allow_database_iceberg = 1;     -- DataLakeCatalog + catalogue REST est en « beta » dans ClickHouse 25.8
DROP DATABASE IF EXISTS lake;
CREATE DATABASE lake
ENGINE = DataLakeCatalog('http://lakekeeper:8181/catalog', 'lakeadmin', 'lakeadmin-secret')
SETTINGS catalog_type = 'rest', warehouse = 'warehouse',
         storage_endpoint = 'http://seaweedfs:8333/warehouse';

SELECT count() FROM lake.`sante.vaccinations`;     -- 15000
```

### 2.4 Postes de travail le jour J

- **Terminal 1** : le client Trino (`docker exec -it trino trino`), texte agrandi (Ctrl +).
- **Terminal 2** : un shell dans `~/Documents/GitHub/ariflow+dbt`, pour `curl`, les écritures simultanées et Python.
- **Onglet 1** : le navigateur de fichiers SeaweedFS (http://localhost:9011/buckets/warehouse/).
- **Onglet 2** : l'interface de Lakekeeper (http://localhost:8181/ui).
- **Onglet 3** : CH-UI (http://localhost:3488), pour la partie 10.

### 2.5 Répétition générale

Fais une répétition complète, note les identifiants de snapshots et les temps, puis lance la [remise à zéro](#7-remise-à-zéro). Le schéma `iceberg.demo_iceberg` ne doit pas exister au début de la présentation.

---

## 3. Déroulé

| #     | Partie                                 | Durée | Fonctionnalité d'Iceberg                                   | Courte |
| ----- | -------------------------------------- | ------ | ----------------------------------------------------------- | ------ |
| 0     | Introduction                           | 2 min  | Le problème des fichiers Parquet bruts                     | ✅     |
| 1     | Anatomie d'une table                   | 5 min  | Fichiers de données et de métadonnées, tables `$`      | ✅     |
| 2     | Le catalogue                           | 3 min  | Le pointeur vers la version actuelle                        |        |
| 3     | Partitionnement caché et statistiques | 4 min  | Ne lire que ce qui est utile                                | ✅     |
| 4     | Transactions ACID                      | 6 min  | `UPDATE`, `DELETE`, `MERGE`, fichiers de suppression  | ✅     |
| 5     | Écritures simultanées                | 2 min  | Concurrence optimiste, sans verrou                          |        |
| 6     | Voyager dans le temps                  | 6 min  | Snapshots, lecture du passé, différences, retour arrière | ✅     |
| 7     | Un autre moteur : Python, et les tags  | 3 min  | Format ouvert, tag `cloture_2025`                         |        |
| 8     | Faire évoluer le schéma              | 4 min  | Ajouter, renommer, supprimer une colonne                    | ✅     |
| 9     | Faire évoluer le partitionnement      | 2 min  | Deux découpages qui coexistent                             |        |
| 10    | Lu par ClickHouse                      | 2 min  | Plusieurs moteurs, mêmes données                          |        |
| 11    | Entretien                              | 3 min  | Compaction, expiration, fichiers orphelins                  |        |
| Bonus | Trier les données                     | 2 min  | `sorted_by`                                               |        |
| —    | Conclusion                             | 2 min  | Les messages à retenir                                     | ✅     |

**Version courte d'environ 20 minutes** : les parties cochées dans la colonne « Courte ». Dans ce cas, fais la partie 6 juste après la partie 4.

---

## 4. Les démonstrations

Chaque partie indique **ce qu'il faut faire**, **ce qu'il faut montrer** et **la phrase à dire** (🗣️). Les requêtes SQL se lancent dans le client Trino (terminal 1).

### 0. Introduction (2 min)

Présente le schéma de la [section 1](#architecture).

> 🗣️ *« Un data lake, au départ, ce sont des fichiers Parquet dans un stockage objet. C'est bon marché et ouvert, mais on ne peut ni modifier une ligne, ni savoir quelle est la bonne version, ni changer une colonne sans tout réécrire. Iceberg ajoute une couche de métadonnées qui transforme ce tas de fichiers en vraie table. »*

### 1. Anatomie d'une table (5 min)

**a) Une table comme une autre**

```sql
SELECT examen, count(*) AS analyses, round(avg(resultat), 2) AS moyenne
FROM iceberg.sante.analyses_labo
GROUP BY examen
ORDER BY analyses DESC;
```

**b) Où et comment elle est stockée**

```sql
SHOW CREATE TABLE iceberg.sante.analyses_labo;          -- format PARQUET, emplacement s3://warehouse/…, partitionnement par mois

SELECT * FROM iceberg.sante."analyses_labo$properties";   -- format-version 2, current-snapshot-id…
```

**c) De quels fichiers elle est faite**

```sql
SELECT regexp_extract(file_path, '[^/]+$') AS fichier,
       record_count AS lignes, file_size_in_bytes AS octets
FROM iceberg.sante."analyses_labo$files"
ORDER BY file_path;
```

**Résultat attendu** : **12 fichiers Parquet**, d'environ 1 200 lignes chacun.

**À montrer** : dans le navigateur SeaweedFS (onglet 1), *warehouse → sante → analyses_labo-… →*

- `data/` : les mêmes 12 fichiers Parquet, un dossier par mois ;
- `metadata/` : les fichiers `*.metadata.json` (la description de la table), `snap-*.avro` (une liste par version) et `*-m0.avro` (les manifests, qui listent les fichiers de données avec leurs statistiques).

```text
metadata.json       schéma, partitionnement, liste des versions (snapshots)
   └─ snap-*.avro       une version = une liste de manifests
        └─ *-m0.avro        un manifest = une liste de fichiers + min/max de chaque colonne
             └─ *.parquet       les données
```

> 🗣️ *« Les données sont des fichiers Parquet ordinaires. Ce qui fait la table, ce sont ces petits fichiers de métadonnées à côté : ils disent quels fichiers font partie de la table, dans quelle version, avec quelles statistiques. »*

Les tables de métadonnées disponibles depuis Trino (guillemets obligatoires à cause du `$`) :

| Table                  | Ce qu'elle contient                                                     |
| ---------------------- | ----------------------------------------------------------------------- |
| `"table$properties"` | Format, emplacement, version actuelle                                   |
| `"table$snapshots"`  | Toutes les versions : date, opération, lignes ajoutées ou supprimées |
| `"table$history"`    | Quelle version était active, et quand                                  |
| `"table$files"`      | Chaque fichier : chemin, type de contenu, lignes, taille, statistiques  |
| `"table$partitions"` | Chaque partition : lignes, nombre de fichiers                           |
| `"table$manifests"`  | Les manifests de la version actuelle                                    |
| `"table$refs"`       | Les branches et les tags                                                |

### 2. Le catalogue (3 min)

Dans le terminal 2, demande à Lakekeeper où se trouve la version actuelle de `analyses_labo` :

```bash
P=$(curl -s "localhost:8181/catalog/v1/config?warehouse=warehouse" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s localhost:8181/catalog/v1/$P/namespaces/sante/tables/analyses_labo | grep -o '"metadata-location":"[^"]*"'
```

**À montrer** :

- le chemin renvoyé : c'est l'un des fichiers `metadata.json` vus à la partie 1 ;
- l'interface de Lakekeeper (onglet 2) : *warehouse → sante → analyses_labo*.

> 🗣️ *« Le catalogue ne garde presque rien : pour chaque table, un pointeur vers son fichier de métadonnées actuel. Mais c'est lui l'arbitre. Une écriture n'est visible que lorsque ce pointeur avance, et il avance d'un coup, pour tout le monde. On le verra bouger dans la partie 4. »*

### 3. Partitionnement caché et statistiques (4 min)

```sql
SELECT partition, record_count AS lignes, file_count AS fichiers
FROM iceberg.sante."analyses_labo$partitions"
ORDER BY partition;
```

| partition                | lignes | fichiers |
| ------------------------ | ------ | -------- |
| {date_analyse_month=660} | 1 254  | 1        |
| {date_analyse_month=661} | 1 199  | 1        |
| …                       | …     | …       |

Le nombre 660 compte les mois écoulés depuis janvier 1970 : 660 correspond à janvier 2025.

```sql
EXPLAIN ANALYZE
SELECT count(*) FROM iceberg.sante.analyses_labo
WHERE date_analyse BETWEEN DATE '2025-03-01' AND DATE '2025-03-31';
```

**À montrer** : la ligne `TableScan`.

```text
TableScan[table = iceberg:sante.analyses_labo … constraint on [date_analyse]]
    Input: 1251 rows (0B), Splits: 1
```

- **`Splits: 1`** : un seul fichier ouvert sur 12, celui de mars.
- **`(0B)`** : aucun octet de données lu. Le nombre de lignes est inscrit dans les métadonnées.
- Le filtre porte sur **`date_analyse`**, une colonne ordinaire. Personne n'a eu à connaître la colonne de partition : c'est le **partitionnement caché**.

> 🗣️ *« Je filtre sur la date, comme dans n'importe quelle base. Iceberg sait que la table est découpée par mois, et ses statistiques lui disent quels fichiers peuvent contenir mars. Résultat : un fichier sur douze, et zéro octet lu pour compter. »*

### 4. Transactions ACID (6 min)

**a) Créer une copie de travail**

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.demo_iceberg;

CREATE TABLE iceberg.demo_iceberg.vaccinations
WITH (partitioning = ARRAY['month(date_vaccination)'])
AS SELECT * FROM iceberg.sante.vaccinations;

SELECT count(*) FROM iceberg.demo_iceberg.vaccinations;                  -- 15 000
```

Dans le terminal 2, note le pointeur actuel :

```bash
curl -s localhost:8181/catalog/v1/$P/namespaces/demo_iceberg/tables/vaccinations | grep -o '"metadata-location":"[^"]*"'
```

**b) Modifier, supprimer, fusionner**

```sql
UPDATE iceberg.demo_iceberg.vaccinations SET statut = 'annulé' WHERE vaccination_id <= 10;
```

Relance la commande `curl` : le numéro du fichier `….metadata.json` a augmenté de 1.

> 🗣️ *« L'UPDATE a écrit de nouveaux fichiers, puis le pointeur a avancé, en une seule opération atomique. Pendant l'écriture, tous les lecteurs voyaient l'ancienne version, complète. Jamais une version à moitié écrite. »*

```sql
DELETE FROM iceberg.demo_iceberg.vaccinations WHERE vaccin = 'BCG' AND numero_dose = 3;

-- Un DELETE ne réécrit pas les fichiers de données : il ajoute des fichiers de suppression
-- content : 0 = données, 1 = suppressions par position, 2 = suppressions par égalité
SELECT content, count(*) AS fichiers, sum(record_count) AS lignes
FROM iceberg.demo_iceberg."vaccinations$files"
GROUP BY content;
```

> 🗣️ *« Le DELETE n'a réécrit aucun fichier de données. Il a ajouté une liste des lignes à ignorer : les lignes `content = 1`. C'est la stratégie merge-on-read : rapide à écrire, et on fait le ménage plus tard, dans la partie 11. »*

```sql
-- MERGE : met à jour ce qui existe, insère ce qui manque (synchronisation d'une source)
MERGE INTO iceberg.demo_iceberg.vaccinations AS t
USING (VALUES (11, 'rattrapé'), (999999, 'nouveau')) AS s(vaccination_id, statut)
ON t.vaccination_id = s.vaccination_id
WHEN MATCHED THEN UPDATE SET statut = s.statut
WHEN NOT MATCHED THEN INSERT (vaccination_id, statut) VALUES (s.vaccination_id, s.statut);

SELECT statut, count(*) FROM iceberg.demo_iceberg.vaccinations GROUP BY statut;
```

> 🗣️ *« UPDATE, DELETE, MERGE sur des fichiers Parquet, avec des transactions. Le MERGE, c'est exactement ce qu'il faut pour synchroniser une source comme DHIS2 sans créer de doublons. »*

### 5. Écritures simultanées (2 min)

Dans le terminal 2, lance **4 insertions en même temps**, depuis 4 sessions différentes :

```bash
for i in 1 2 3 4; do
  docker exec trino trino --execute \
    "INSERT INTO iceberg.demo_iceberg.vaccinations (vaccination_id, statut) VALUES (${i}000000, 'parallele')" &
done; wait
```

```sql
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations WHERE statut = 'parallele';   -- 4

SELECT committed_at, operation, summary['added-records'] AS ajoutees
FROM iceberg.demo_iceberg."vaccinations$snapshots"
ORDER BY committed_at DESC
LIMIT 4;                                                                            -- 4 versions « append »
```

> 🗣️ *« Aucun verrou. Chaque écrivain prépare sa version, puis demande au catalogue de valider. Si un autre est passé juste avant, il vérifie qu'il n'y a pas de conflit et réessaie. Quatre versions, aucune ligne perdue. C'est ce qui permet à Airflow et à dbt d'écrire en même temps. »*

### 6. Voyager dans le temps (6 min)

Chaque écriture a créé une **version** de la table, appelée snapshot.

```sql
SELECT snapshot_id, committed_at, operation,
       summary['added-records']   AS ajoutees,
       summary['deleted-records'] AS supprimees,
       summary['total-records']   AS total
FROM iceberg.demo_iceberg."vaccinations$snapshots"
ORDER BY committed_at;
```

Note le `snapshot_id` de la **première** ligne (juste après le `CREATE TABLE AS`) et celui de la **dernière**.

```sql
-- Relire la table telle qu'elle était à la 1re version
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations FOR VERSION AS OF <id_du_1er_snapshot>;   -- 15 000
SELECT statut, count(*) FROM iceberg.demo_iceberg.vaccinations FOR VERSION AS OF <id_du_1er_snapshot> GROUP BY 1;

-- ou à une date précise (prendre une heure entre deux committed_at)
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations
FOR TIMESTAMP AS OF TIMESTAMP '2026-11-20 10:00:00 UTC';

-- Qu'est-ce qui a changé entre deux versions ? (piste d'audit)
SELECT _change_type, count(*) AS lignes
FROM TABLE(iceberg.system.table_changes(
    schema_name       => 'demo_iceberg',
    table_name        => 'vaccinations',
    start_snapshot_id => <id_du_1er_snapshot>,      -- exclu
    end_snapshot_id   => <id_du_dernier_snapshot>))
GROUP BY _change_type;
```

**À tester pendant la répétition.** `table_changes` existe dans Trino 484, mais peut refuser un intervalle qui contient des `UPDATE` ou des `DELETE`. Dans ce cas, prends comme intervalle les 4 insertions de la partie 5 : la fonction renvoie 4 lignes `insert`. Si elle échoue quand même, saute ce bloc.

```sql
-- Annuler toutes les modifications : revenir à la 1re version
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE rollback_to_snapshot(<id_du_1er_snapshot>);
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations;                     -- de nouveau 15 000
```

Si `rollback_to_snapshot` est refusé, utilise l'ancienne syntaxe : `CALL iceberg.system.rollback_to_snapshot('demo_iceberg', 'vaccinations', <id>)`.

> 🗣️ *« Une erreur de chargement ? On relit l'état d'hier, on voit ce qui a changé, ou on revient en arrière en une commande, sans restaurer de sauvegarde. Pour des données de santé, c'est aussi une piste d'audit. »*

### 7. Un autre moteur : Python, et les tags (3 min)

Un **tag** donne un nom permanent à une version, par exemple la clôture d'une année. Trino lit les tags mais ne sait pas les créer : on utilise **PyIceberg**, la bibliothèque Python qu'utilise Airflow. C'est aussi l'occasion de montrer qu'un autre moteur lit et modifie la même table.

Dans le terminal 2 :

```bash
docker run --rm --network datalake_default python:3.12-slim sh -c 'pip install -q --root-user-action=ignore "pyiceberg[pyarrow]" && python -c "
from pyiceberg.catalog import load_catalog
cat = load_catalog(\"lk\", type=\"rest\", uri=\"http://lakekeeper:8181/catalog\", warehouse=\"warehouse\",
                   **{\"s3.access-key-id\": \"lakeadmin\", \"s3.secret-access-key\": \"lakeadmin-secret\"})
t = cat.load_table(\"demo_iceberg.vaccinations\")
print(\"Lignes BCG lues par Python :\", t.scan(row_filter=\"vaccin == \x27BCG\x27\").to_arrow().num_rows)
t.manage_snapshots().create_tag(t.current_snapshot().snapshot_id, \"cloture_2025\").commit()
print(\"Tag cloture_2025 ->\", t.current_snapshot().snapshot_id)
"'
```

`pip install` prend environ 30 secondes : lance la commande pendant que tu parles.

Le conteneur doit être dans le réseau `datalake_default`. En effet, Lakekeeper indique aux clients l'adresse S3 de son warehouse, `http://seaweedfs:8333`, et PyIceberg l'utilise : ce nom n'existe que dans ce réseau. La lecture a été vérifiée le 19/11/2026 sur `sante.vaccinations` : 2 527 lignes BCG, comme dans Trino.

Puis, dans le client Trino :

```sql
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations WHERE vaccin = 'BCG';      -- même nombre que Python

SELECT * FROM iceberg.demo_iceberg."vaccinations$refs";                           -- main (branche) et cloture_2025 (tag)

SELECT count(*) FROM iceberg.demo_iceberg.vaccinations FOR VERSION AS OF 'cloture_2025';
```

> 🗣️ *« Python a lu la table, sans Trino, et le même nombre sort des deux côtés. Puis il a posé un tag, que Trino voit immédiatement. Ce tag fige la version : l'entretien de la partie 11 supprimera les vieilles versions, mais pas celle-ci. Idéal pour un rapport annuel qu'on doit pouvoir reproduire à l'identique. »*

### 8. Faire évoluer le schéma (4 min)

```sql
-- Ajouter une colonne : instantané, aucun fichier réécrit
ALTER TABLE iceberg.demo_iceberg.vaccinations ADD COLUMN lot_vaccin varchar;
SELECT vaccination_id, vaccin, lot_vaccin FROM iceberg.demo_iceberg.vaccinations LIMIT 5;   -- NULL pour l'existant

-- Renommer : aucun fichier réécrit, et les anciens fichiers restent lisibles
ALTER TABLE iceberg.demo_iceberg.vaccinations RENAME COLUMN statut TO statut_dose;
SELECT statut_dose, count(*) FROM iceberg.demo_iceberg.vaccinations GROUP BY 1;
```

> 🗣️ *« Les fichiers Parquet contiennent toujours une colonne nommée `statut`. Pourtant la lecture fonctionne : Iceberg suit les colonnes par un identifiant, pas par leur nom. »*

La preuve par l'absurde : supprimer une colonne, puis en recréer une du même nom.

```sql
UPDATE iceberg.demo_iceberg.vaccinations SET lot_vaccin = 'LOT-A' WHERE vaccination_id <= 5;
ALTER TABLE iceberg.demo_iceberg.vaccinations DROP COLUMN lot_vaccin;
ALTER TABLE iceberg.demo_iceberg.vaccinations ADD COLUMN lot_vaccin varchar;

SELECT vaccination_id, lot_vaccin FROM iceberg.demo_iceberg.vaccinations WHERE vaccination_id <= 5;   -- NULL
```

> 🗣️ *« Avec un simple dossier Parquet, la nouvelle colonne relirait les anciennes valeurs `LOT-A`. Ici, elle a un nouvel identifiant : c'est une vraie nouvelle colonne, vide. Pas de données fantômes. Le jour où DHIS2 ajoute ou renomme un champ, le data lake suit sans rien recopier. »*

### 9. Faire évoluer le partitionnement (2 min)

```sql
-- Les nouvelles données seront découpées par mois ET par vaccin
ALTER TABLE iceberg.demo_iceberg.vaccinations
SET PROPERTIES partitioning = ARRAY['month(date_vaccination)', 'vaccin'];

INSERT INTO iceberg.demo_iceberg.vaccinations (vaccination_id, vaccin, date_vaccination, statut_dose)
VALUES (2000001, 'BCG', DATE '2026-11-19', 'nouveau');

-- Les deux découpages coexistent : vaccin = NULL pour les anciens fichiers, renseigné pour le nouveau
SELECT partition, record_count AS lignes, file_count AS fichiers
FROM iceberg.demo_iceberg."vaccinations$partitions"
ORDER BY partition.date_vaccination_month DESC
LIMIT 5;

-- Et les requêtes n'y voient aucune différence
SELECT vaccin, count(*) FROM iceberg.demo_iceberg.vaccinations GROUP BY vaccin;
```

> 🗣️ *« Avec Hive, changer le partitionnement, c'était tout réécrire. Ici, les anciens fichiers gardent leur découpage, les nouveaux suivent le nouveau, et les requêtes fonctionnent sur les deux. »*

### 10. Lu par ClickHouse (2 min)

**Prérequis** : ClickHouse tourne, et la base `lake` pointe vers Lakekeeper ([point 2.3](#23-clickhouse-partie-10-facultatif)).

Dans **CH-UI** (onglet 3) :

```sql
SELECT vaccin, count() AS doses
FROM lake.`demo_iceberg.vaccinations`
GROUP BY vaccin
ORDER BY doses DESC;
```

**À montrer** : les mêmes chiffres que la dernière requête Trino de la partie 9, y compris la ligne insérée et la colonne renommée.

> 🗣️ *« Trino a écrit, Python a lu et posé un tag, ClickHouse relit. Trois moteurs, une seule copie des données, au même état. C'est ça, un format de table ouvert. »*

### 11. Entretien (3 min)

Comme Iceberg ne modifie jamais un fichier existant, les fichiers s'accumulent : petits fichiers, fichiers de suppression, anciennes versions.

```sql
-- État avant
SELECT content, count(*) AS fichiers, sum(record_count) AS lignes
FROM iceberg.demo_iceberg."vaccinations$files"
GROUP BY content;

-- Compaction : fusionner les petits fichiers et appliquer les suppressions
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE optimize;

-- État après : moins de fichiers, plus de fichiers content = 1
SELECT content, count(*) AS fichiers, sum(record_count) AS lignes
FROM iceberg.demo_iceberg."vaccinations$files"
GROUP BY content;

-- Supprimer les versions de plus de 7 jours, puis les fichiers que plus rien n'utilise
-- (7 jours minimum : seuil imposé par défaut par Trino)
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE remove_orphan_files(retention_threshold => '7d');
```

Les fichiers de suppression présents avant `optimize` viennent de l'`UPDATE` de la partie 8. Ceux de la partie 4 ont été retirés de la version actuelle par le retour arrière de la partie 6.

Les tables créées pendant la démonstration ont moins de 7 jours : `expire_snapshots` et `remove_orphan_files` ne suppriment donc rien ici. On montre la commande, pas son effet.

> 🗣️ *« Comme une base de données, un data lake s'entretient. Ces commandes se planifient dans Airflow, chaque nuit, et accélèrent tous les moteurs à la fois. Les versions marquées d'un tag, comme `cloture_2025`, sont protégées de l'expiration. »*

### Bonus. Trier les données pour lire moins (2 min)

Le partitionnement range les données par dossier. Le **tri** range les lignes à l'intérieur de chaque fichier. Les statistiques min/max deviennent alors très sélectives, et Trino peut ignorer des morceaux de fichiers entiers.

```sql
CREATE TABLE iceberg.demo_iceberg.vacc_triees
WITH (partitioning = ARRAY['month(date_vaccination)'], sorted_by = ARRAY['etablissement_id'])
AS SELECT * FROM iceberg.sante.vaccinations;

EXPLAIN ANALYZE SELECT count(*) FROM iceberg.demo_iceberg.vacc_triees WHERE etablissement_id = 7;
EXPLAIN ANALYZE SELECT count(*) FROM iceberg.sante.vaccinations      WHERE etablissement_id = 7;
```

**À montrer** : dans la ligne `TableScan` des deux plans, comparer `Input` (lignes et octets lus).

**À tester pendant la répétition.** Avec 15 000 lignes et un fichier par mois, l'écart peut être faible : c'est sur des millions de lignes que le tri fait la différence. Si l'écart n'est pas visible, présente seulement le principe.

---

## 5. Conclusion

### Les six messages à retenir

1. **Une vraie table sur des fichiers ouverts** : des fichiers Parquet ordinaires, plus des métadonnées qui décrivent la table.
2. **Des transactions** : `UPDATE`, `DELETE` et `MERGE`, sans jamais exposer une écriture à moitié faite, et des écritures simultanées sans verrou.
3. **Un catalogue arbitre** : Lakekeeper garde le pointeur vers la version actuelle et le fait avancer de façon atomique.
4. **Des versions** : relire le passé, voir ce qui a changé, figer une version avec un tag, revenir en arrière en une commande.
5. **De l'évolution sans réécriture** : ajouter, renommer, supprimer des colonnes, changer le partitionnement.
6. **Un format ouvert** : Trino, Python et ClickHouse lisent et écrivent les mêmes tables, sans copie.

### Questions fréquentes

| Question                                                 | Réponse                                                                                                                                                                                                                                                                           |
| -------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Iceberg est-il une base de données ?                    | Non. C'est un **format de table** : une spécification et des bibliothèques. Les calculs sont faits par les moteurs (Trino, Spark, ClickHouse…), le stockage par SeaweedFS.                                                                                                |
| Que se passe-t-il si on perd le catalogue ?              | Les fichiers sont toujours là, mais plus personne ne sait quelle version est la bonne. On peut réenregistrer chaque table à partir de son dernier `metadata.json` (`system.register_table`). C'est pourquoi le catalogue et le stockage se sauvegardent **ensemble**. |
| Iceberg ou Delta Lake ?                                  | Les deux font des tables transactionnelles. Iceberg se distingue par son ouverture à de nombreux moteurs, son partitionnement caché et l'évolution du partitionnement. Voir [ICEBERG.md, section 12](ICEBERG.md#12-comparaison-avec-dautres-solutions).                          |
| L'historique ne fait-il pas exploser le stockage ?       | Si, sans entretien. `expire_snapshots` supprime les vieilles versions, et `remove_orphan_files` les fichiers inutiles. On choisit la durée de conservation selon le besoin de retour arrière.                                                                                |
| Qui a le droit de lire ou modifier une table ?           | Aujourd'hui, tout client qui atteint le catalogue. L'étape suivante est l'authentification (Keycloak) et les droits par table (OpenFGA) dans Lakekeeper.                                                                                                                          |
| Peut-on supprimer un fichier à la main dans SeaweedFS ? | **Jamais.** Les métadonnées continueraient à le référencer, et la table deviendrait illisible. On passe toujours par `DELETE`, `DROP TABLE` ou les procédures d'entretien.                                                                                         |

---

## 6. Plan B

| Problème pendant la démonstration      | Solution de repli                                                                                                                           |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `Cannot obtain metadata`               | Le catalogue ne répond plus : `cd dataLake && docker compose ps`, `lakekeeper` doit être `healthy`, sinon `docker compose up -d`. |
| `CREATE TABLE … already exists`       | La remise à zéro n'a pas été faite : lance la [section 7](#7-remise-à-zéro).                                                           |
| `table_changes` est refusé (partie 6) | Saute ce bloc : `$snapshots` montre déjà ce qui a changé et quand.                                                                     |
| `rollback_to_snapshot` est refusé     | `CALL iceberg.system.rollback_to_snapshot('demo_iceberg', 'vaccinations', <id>)`.                                                         |
| La commande Python échoue (partie 7)    | Pas de réseau pour `pip install` : montre la table `$refs` (branche `main`) et explique le principe du tag.                          |
| ClickHouse ne répond pas (partie 10)    | Passe à la partie 11, et montre une capture d'écran prise pendant la répétition.                                                        |
| Trino est lent ou ne répond plus        | `docker restart trino`, puis attendre le statut `healthy`.                                                                              |
| Pas de réseau ou de projecteur          | Utilise des captures d'écran de chaque partie, préparées pendant la répétition.                                                        |

---

## 7. Remise à zéro

À lancer après chaque répétition, et après la présentation. Seul le schéma `demo_iceberg` est supprimé ; les tables `iceberg.sante.*` ne sont pas touchées.

```sql
DROP TABLE IF EXISTS iceberg.demo_iceberg.vaccinations;     -- supprime aussi le tag cloture_2025
DROP TABLE IF EXISTS iceberg.demo_iceberg.vacc_triees;
DROP SCHEMA IF EXISTS iceberg.demo_iceberg;

SHOW SCHEMAS FROM iceberg;                                    -- demo_iceberg ne doit plus apparaître
```

---

## 8. Dépannage

| Symptôme                                                                           | Cause                                                                               | Solution                                                                                            |
| ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| `No such container: trino`                                                        | La commande `docker` vise le moteur Docker natif                                  | `docker context use desktop-linux`                                                                |
| `A warehouse 's3://warehouse/' does not exist`                                    | `trino/catalog/iceberg.properties` donne l'adresse S3 au lieu du nom du warehouse | `iceberg.rest-catalog.warehouse=warehouse`, puis `docker compose restart trino`                 |
| `Location does not exist: s3://warehouse/.../metadata.json`                       | Le catalogue pointe vers un fichier absent de SeaweedFS                             | Voir [ICEBERG.md, section 14](ICEBERG.md#14-dépannage)                                              |
| `Connection refused` sur `localhost:8080` juste après un redémarrage de Trino | Trino n'a pas fini de démarrer                                                     | Attendre que `docker compose ps` affiche `(healthy)`                                            |
| `Schema 'demo_iceberg' does not exist`                                            | La partie 4 n'a pas commencé par `CREATE SCHEMA`                                 | `CREATE SCHEMA IF NOT EXISTS iceberg.demo_iceberg;`                                               |
| La commande `curl` du pointeur n'affiche rien                                     | La variable `P` est vide, ou la table n'existe pas encore                         | Relancer la ligne `P=$(...)`, et vérifier `SHOW TABLES FROM iceberg.demo_iceberg`              |
| `Retention specified (…) is shorter than the minimum retention`                  | `expire_snapshots` refuse un seuil de moins de 7 jours                            | Garder `'7d'`, ou abaisser `iceberg.expire-snapshots.min-retention` dans `iceberg.properties` |
| `Table cannot have empty namespace` dans CH-UI                                    | La table est appelée sans son namespace                                            | Écrire ``lake.`demo_iceberg.vaccinations` ``                                                       |
| Python : `Could not resolve host: seaweedfs` (partie 7)                           | Le conteneur n'est pas dans le réseau du data lake                                 | Garder `--network datalake_default` et `uri=http://lakekeeper:8181/catalog`                     |
| `DatabaseDataLake with Iceberg Rest catalog is beta`                              | Réglage beta non activé dans ClickHouse 25.8                                      | `SET allow_database_iceberg = 1;` avant le `CREATE DATABASE lake`                               |
| CH-UI : la table `demo_iceberg.vaccinations` est introuvable                      | La base `lake` pointe encore vers l'ancien catalogue `iceberg-rest`             | Recréer la base `lake` ([point 2.3](#23-clickhouse-partie-10-facultatif))                         |
