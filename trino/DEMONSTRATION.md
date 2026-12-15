# Démonstration Trino : le moteur SQL du data lake

Ce document est le guide complet de la démonstration de Trino. Il contient la préparation, le déroulé, toutes les requêtes à lancer, les messages à faire passer et les solutions de repli.

**Le message central.** ClickHouse est un **entrepôt rapide**. Trino est un **moteur SQL sans stockage**, qui interroge **et écrit** dans toutes les sources. Il gère en particulier tout le cycle de vie du data lake Iceberg : écritures transactionnelles, versions, évolution du schéma et entretien.

**Durée.** Environ 45 minutes, questions comprises (15 minutes en version courte, 35 minutes sans les parties « bis » ni le bonus).

**Données.** Toutes les données sont **fictives**. Les tables de démonstration sont dans le data lake Iceberg (`iceberg.sante.*`) et dans ClickHouse (`clickhouse.sante.*`).

**Règle de sécurité.** Toutes les écritures se font dans un schéma dédié, **`iceberg.demo`**, créé pour la démonstration. Les tables `iceberg.sante.*` ne sont jamais modifiées.

Voir aussi la démonstration ClickHouse : [../clickhouse/DEMONSTRATION.md](../clickhouse/DEMONSTRATION.md), la démonstration consacrée uniquement à Iceberg : [../dataLake/DEMONSTRATION_ICEBERG.md](../dataLake/DEMONSTRATION_ICEBERG.md), et la documentation Iceberg : [../dataLake/ICEBERG.md](../dataLake/ICEBERG.md).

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
                     ┌──────────────── Trino (moteur SQL, sans stockage) ───────────────┐
                     │                                                                  │
   iceberg  ─────────┤  lit + ÉCRIT  : data lake SeaweedFS (Parquet + métadonnées)      │
   clickhouse ───────┤  lit + écrit  : entrepôt ClickHouse                              │
   opensearch ───────┤  lit          : moteur de recherche (non démarré)                │
                     └──────────────────────────────────────────────────────────────────┘
                           ▲ dbt (transformations), Superset, Python…
```

### Services

Tout tourne dans **Docker Desktop** (contexte Docker `desktop-linux`).

| Service                                          | Adresse                                                 | Identifiants                                        |
| ------------------------------------------------ | ------------------------------------------------------- | --------------------------------------------------- |
| Trino 484 : interface web                        | http://localhost:8084                                   | n'importe quel nom d'utilisateur, sans mot de passe |
| Trino : client en ligne de commande              | `docker exec -it trino trino`                         | —                                                  |
| Navigateur de fichiers SeaweedFS                 | http://localhost:9011/buckets/                          | aucun (accès local uniquement)                     |
| Catalogue Iceberg Lakekeeper : interface web     | http://localhost:8181/ui                                | (pas d'authentification pour l'instant)             |
| Catalogue Iceberg Lakekeeper : API REST          | http://localhost:8181/catalog (warehouse `warehouse`) | (pas d'authentification pour l'instant)             |
| CH-UI (pour voir le résultat côté ClickHouse) | http://localhost:3488                                   | `default` / `clickhouse`                        |

### Les catalogues Trino

Un catalogue est une source de données déclarée dans `trino/catalog/*.properties`. Une table se nomme toujours `catalogue.schéma.table`.

| Catalogue      | Source                                                             | Accès depuis Trino                                | État                                   |
| -------------- | ------------------------------------------------------------------ | -------------------------------------------------- | --------------------------------------- |
| `iceberg`    | Data lake : catalogue Lakekeeper + fichiers Parquet dans SeaweedFS | `host.docker.internal:8181/catalog` et `:9010` | ✅                                      |
| `clickhouse` | Entrepôt ClickHouse                                               | `host.docker.internal:8124`                      | ✅ une fois ClickHouse démarré        |
| `opensearch` | OpenSearch                                                         | `host.docker.internal:9200`                      | ⚠️ non démarré, hors démonstration |

### Les données utilisées

| Table                                | Contenu                                                                      |
| ------------------------------------ | ---------------------------------------------------------------------------- |
| `iceberg.sante.vaccinations`       | 15 000 vaccinations (BCG, Fièvre jaune, Paludisme RTS,S…, doses 1 à 3)    |
| `iceberg.sante.analyses_labo`      | 15 000 analyses de laboratoire, partitionnées par mois, 12 fichiers Parquet |
| `iceberg.sante.stocks_medicaments` | 720 lignes de stock                                                          |
| `clickhouse.sante.etablissements`  | 200 établissements, avec leur région et leur district                      |
| `clickhouse.sante.consultations`   | environ 367 000 consultations                                                |

---

## 2. Préparation, la veille

### 2.1 Démarrer les services

```bash
docker context use desktop-linux
cd ~/Documents/GitHub/ariflow+dbt
(cd dataLake   && docker compose up -d)     # SeaweedFS + catalogue Lakekeeper (et sa base PostgreSQL)
(cd clickhouse && docker compose up -d)     # pour la partie 5 (fédération)
(cd trino      && docker compose up -d)
docker ps --format '{{.Names}}\t{{.Status}}' | grep -E '^(trino|clickhouse|seaweedfs|lakekeeper|lakekeeper-db)\b'
```

Les 5 conteneurs doivent avoir le statut `Up`, et non `Restarting`. `trino`, `lakekeeper` et `lakekeeper-db` doivent être `(healthy)`.

Pour la [partie 3 bis](#3-bis-figer-une-version-avec-un-tag-2-min) (tags), télécharge à l'avance l'image Python, pour ne pas dépendre du réseau le jour J :

```bash
docker pull python:3.12-slim
```

### 2.2 Vérifier que Trino voit ses sources

```bash
docker exec -i trino trino --execute "SHOW CATALOGS"
docker exec -i trino trino --execute "SELECT count(*) FROM iceberg.sante.vaccinations"     # 15000
docker exec -i trino trino --execute "SELECT count(*) FROM clickhouse.sante.consultations"  # ~367 000
```

Si la dernière commande échoue avec `Connection refused`, ClickHouse ne tourne pas : voir le [dépannage](#8-dépannage).

### 2.3 Postes de travail le jour J

- **Terminal 1** : le client Trino, ouvert avec `docker exec -it trino trino`, avec le texte agrandi (Ctrl +).
- **Onglet 1** : l'interface web de Trino (http://localhost:8084). Chaque requête y apparaît en direct, avec ses étapes et son temps.
- **Onglet 2** : le navigateur de fichiers SeaweedFS, ouvert sur http://localhost:9011/buckets/warehouse/.
- **Onglet 3** : CH-UI, pour la fin de la partie 5.
- **Onglet 4** : l'interface de Lakekeeper (http://localhost:8181/ui), pour les parties 2 et 3 bis.
- **Terminal 2** : un shell ordinaire dans `~/Documents/GitHub/ariflow+dbt/trino`, pour les parties 2 bis et 3 bis.

### 2.4 Répétition générale

Fais une répétition complète, note les identifiants de snapshots et les temps, puis lance la [remise à zéro](#7-remise-à-zéro). Le schéma `iceberg.demo` doit être vide au début de la présentation.

---

## 3. Déroulé

| #     | Partie                                    | Durée | Ce que ça montre                                                                                             |
| ----- | ----------------------------------------- | ------ | ------------------------------------------------------------------------------------------------------------- |
| 0     | Introduction                              | 2 min  | Le rôle de Trino dans l'architecture                                                                         |
| 1     | Un SQL pour toutes les sources            | 4 min  | Catalogues, schémas, interface web                                                                           |
| 1 bis | Requêtes directes sur les tables Iceberg | 6 min  | Une table qui se décrit elle-même : fichiers, partitions, versions                                          |
| 2     | Écrire dans le data lake (ACID)          | 7 min  | `CREATE TABLE AS`, `UPDATE`, `DELETE`, `MERGE`, le pointeur du catalogue, les fichiers de suppression |
| 2 bis | Écritures simultanées                   | 2 min  | Contrôle de concurrence optimiste : pas de verrou, pas d'écriture perdue                                    |
| 3     | Voyager dans le temps                     | 6 min  | Snapshots, `FOR VERSION AS OF`, ce qui a changé (`table_changes`), retour arrière                       |
| 3 bis | Figer une version avec un tag             | 2 min  | Tag `cloture_2025`, table `$refs`                                                                         |
| 4     | Faire évoluer une table sans la casser   | 6 min  | Ajouter, renommer, supprimer une colonne ; changer le partitionnement                                         |
| 5     | Fédération : Iceberg + ClickHouse       | 5 min  | Une requête sur deux systèmes                                                                               |
| 6     | Entretien du data lake                    | 3 min  | Compaction, fichiers de suppression, expiration des snapshots                                                 |
| Bonus | Trier les données                        | 2 min  | `sorted_by` : moins de fichiers lus                                                                         |
| —    | Conclusion                                | 2 min  | Trino et ClickHouse : complémentaires                                                                        |

**Version courte de 15 minutes** : parties 0, 2, 3 et 5.

**Version de 35 minutes** : toutes les parties sauf 2 bis, 3 bis et le bonus. La démonstration complète dure environ 45 minutes.

**Fonctionnalités d'Iceberg couvertes par la démonstration complète** : transactions ACID, écritures simultanées, rôle du catalogue, fichiers de suppression (*merge-on-read*), historique et retour dans le temps, différences entre versions, tags, évolution du schéma (ajout, renommage, suppression), partitionnement caché et évolutif, statistiques et tri, maintenance, lecture par plusieurs moteurs. Seul le contrôle d'accès manque : il sera ajouté quand l'authentification de Lakekeeper sera activée.

---

## 4. Les démonstrations

Chaque partie indique **ce qu'il faut faire**, **ce qu'il faut montrer** et **la phrase à dire** (🗣️). Les requêtes se lancent dans le client Trino (terminal 1).

### 0. Introduction (2 min)

Présente le schéma de la [section 1](#architecture).

> 🗣️ *« Trino ne stocke rien. Il parle SQL à toutes nos sources, et surtout il sait écrire dans le data lake Iceberg, ce que ClickHouse ne fait pas. »*

### 1. Un SQL pour toutes les sources (4 min)

```sql
SHOW CATALOGS;                                  -- clickhouse, iceberg, opensearch, system
SHOW SCHEMAS FROM iceberg;                      -- raw, raw_dhis2, raw_alfresco, sante, staging…
SHOW TABLES  FROM iceberg.sante;
SHOW CREATE TABLE iceberg.sante.analyses_labo;  -- format PARQUET, partitionnée par mois

SELECT examen, count(*) AS analyses, round(avg(resultat), 2) AS moyenne
FROM iceberg.sante.analyses_labo
GROUP BY examen
ORDER BY analyses DESC;
```

**À montrer** :

- le nommage en trois niveaux, `catalogue.schéma.table` ;
- dans `SHOW CREATE TABLE`, le format `PARQUET`, l'emplacement dans SeaweedFS (`s3://warehouse/…`) et le partitionnement `month(date_analyse)` ;
- la requête qui apparaît dans l'interface web de Trino.

> 🗣️ *« Un seul langage, un seul point d'accès, quelle que soit la technologie qui stocke les données. »*

### 1 bis. Requêtes directes sur les tables Iceberg (6 min)

Cette partie montre qu'une table Iceberg se lit comme une table SQL, et qu'**elle se décrit elle-même** grâce à ses métadonnées. Les résultats indiqués ont été obtenus sur `iceberg.sante.analyses_labo`.

#### a) Lire les données : une table comme une autre

```sql
SELECT examen, count(*) AS analyses, round(avg(resultat), 2) AS moyenne, count_if(anormal) AS anormaux
FROM iceberg.sante.analyses_labo
GROUP BY examen
ORDER BY analyses DESC;
```

| examen        | analyses | moyenne | anormaux |
| ------------- | -------- | ------- | -------- |
| Créatinine   | 3 808    | 15,67   | 2 424    |
| Hémoglobine  | 3 760    | 11,05   | 1 855    |
| Glycémie     | 3 726    | 1,59    | 2 865    |
| TDR paludisme | 3 706    | 0,27    | 1 011    |

> 🗣️ *« Ce sont des fichiers Parquet dans SeaweedFS, et pourtant je les interroge comme une table de base de données. »*

#### b) Où sont les données ? La table `$properties`

```sql
SELECT * FROM iceberg.sante."analyses_labo$properties";
```

| key                 | value                                         |
| ------------------- | --------------------------------------------- |
| format              | iceberg/PARQUET                               |
| location            | s3://warehouse/sante/analyses_labo-978cfb21… |
| format-version      | 2                                             |
| current-snapshot-id | 6684215106291610939                           |

> 🗣️ *« La table sait où sont ses fichiers, dans quel format, et quelle est sa version actuelle. »*

#### c) De quels fichiers est-elle faite ? La table `$files`

```sql
SELECT regexp_extract(file_path, '[^/]+$') AS fichier,
       record_count AS lignes, file_size_in_bytes AS octets
FROM iceberg.sante."analyses_labo$files"
ORDER BY file_path;
```

**Résultat attendu** : **12 fichiers Parquet**, d'environ 1 200 lignes et 10 Ko chacun.

**À montrer** : ouvre le navigateur de fichiers SeaweedFS sur *warehouse → sante → analyses_labo-… → data* : ce sont exactement les mêmes fichiers.

> 🗣️ *« Chaque fichier Parquet de SeaweedFS est référencé ici, avec son nombre de lignes et sa taille. »*

#### d) Comment est-elle découpée ? La table `$partitions`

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

Le nombre 660 compte les **mois écoulés depuis janvier 1970** : 660 correspond à janvier 2025, 661 à février 2025, etc. Il y a donc une partition, et un fichier, par mois.

#### e) L'effet du partitionnement : ne lire que le mois utile

```sql
EXPLAIN ANALYZE
SELECT count(*) FROM iceberg.sante.analyses_labo
WHERE date_analyse BETWEEN DATE '2025-03-01' AND DATE '2025-03-31';
```

**À montrer** : dans le résultat, la ligne `TableScan` :

```text
TableScan[table = iceberg:sante.analyses_labo … constraint on [date_analyse]]
    Input: 1251 rows (0B), Splits: 1
```

- **`Splits: 1`** : Trino n'a ouvert **qu'un seul fichier sur 12**, celui de mars.
- **`1251 rows (0B)`** : il a compté les lignes sans lire **aucun octet** de données. Le nombre de lignes est inscrit dans les métadonnées du fichier.

> 🗣️ *« Je demande le mois de mars : Trino n'ouvre qu'un fichier sur douze, et il compte les lignes sans même lire les données. Sur des années d'historique, c'est ce qui fait la différence. »*

#### f) L'historique des versions : `$snapshots` et `$history`

```sql
SELECT snapshot_id, committed_at, operation,
       summary['added-records'] AS ajoutees,
       summary['total-records'] AS total
FROM iceberg.sante."analyses_labo$snapshots";

SELECT * FROM iceberg.sante."analyses_labo$history";
```

| snapshot_id         | committed_at            | operation | ajoutees | total  |
| ------------------- | ----------------------- | --------- | -------- | ------ |
| 6684215106291610939 | 2026-11-05 12:15:30 UTC | append    | 15 000   | 15 000 |

> 🗣️ *« Chaque écriture crée une version datée. Ici, une seule : le chargement initial de 15 000 lignes, le 5 novembre. »*

#### g) Relire une version passée

```sql
SELECT count(*) FROM iceberg.sante.analyses_labo FOR VERSION AS OF 6684215106291610939;

-- ou à une date :
SELECT count(*) FROM iceberg.sante.analyses_labo
FOR TIMESTAMP AS OF TIMESTAMP '2026-11-06 00:00:00 UTC';
```

**Résultat attendu** : 15 000. Sur cette table, la version passée est identique à l'actuelle, car rien n'a changé depuis le chargement. L'effet devient visible dans la [partie 3](#3-voyager-dans-le-temps-5-min), après les modifications de la partie 2.

#### Les tables de métadonnées disponibles

| Table                  | Ce qu'elle contient                                                              |
| ---------------------- | -------------------------------------------------------------------------------- |
| `"table$properties"` | Format, emplacement, version actuelle                                            |
| `"table$snapshots"`  | Toutes les versions : date, opération, lignes ajoutées ou supprimées          |
| `"table$history"`    | Quelle version était active, et quand                                           |
| `"table$files"`      | Chaque fichier Parquet : chemin, lignes, taille                                  |
| `"table$partitions"` | Chaque partition : lignes, nombre de fichiers                                    |
| `"table$manifests"`  | Les fichiers d'index qui listent les fichiers de données                        |
| `"table$refs"`       | Les branches et les tags (`main` et, après la partie 3 bis, `cloture_2025`) |

Les guillemets sont obligatoires autour du nom, par exemple `"analyses_labo$files"`, à cause du `$`.

#### Les mêmes données, vues depuis ClickHouse

Les données se lisent aussi directement depuis **ClickHouse**, grâce à sa base `lake` (dans CH-UI) :

```sql
SELECT examen, count() FROM lake.`sante.analyses_labo` GROUP BY examen;
```

> 🗣️ *« ClickHouse lit les mêmes fichiers. Mais c'est Trino qui donne accès aux métadonnées, et qui peut écrire dans Iceberg. »*

### 2. Écrire dans le data lake avec des transactions ACID (7 min)

```sql
-- Un espace de démonstration
CREATE SCHEMA IF NOT EXISTS iceberg.demo;

-- Copie d'une table, partitionnée par mois
CREATE TABLE iceberg.demo.vaccinations
WITH (partitioning = ARRAY['month(date_vaccination)'])
AS SELECT * FROM iceberg.sante.vaccinations;

SELECT count(*) FROM iceberg.demo.vaccinations;                         -- 15 000
```

**À montrer : le pointeur du catalogue.** Dans le terminal 2, demande à Lakekeeper où se trouve la version actuelle de la table :

```bash
P=$(curl -s "localhost:8181/catalog/v1/config?warehouse=warehouse" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s localhost:8181/catalog/v1/$P/namespaces/demo/tables/vaccinations | grep -o '"metadata-location":"[^"]*"'
# → ".../metadata/00000-....metadata.json"
```

Garde ce terminal ouvert : tu relanceras la dernière commande après l'`UPDATE`. Montre aussi la table dans l'interface de Lakekeeper (onglet 4) : *warehouse → demo → vaccinations*.

```sql
-- Modifier, supprimer : impossible avec de simples fichiers Parquet, possible avec Iceberg
UPDATE iceberg.demo.vaccinations SET statut = 'annulé' WHERE vaccination_id <= 10;
```

Relance la commande `curl` : le pointeur est passé à `00001-....metadata.json`.

> 🗣️ *« Valider une écriture, c'est faire avancer ce pointeur, en une seule opération atomique. C'est le catalogue, Lakekeeper, qui le garantit. Tant que le pointeur n'a pas bougé, personne ne voit les nouvelles données. »*

```sql
DELETE FROM iceberg.demo.vaccinations WHERE vaccin = 'BCG' AND numero_dose = 3;

-- Un DELETE ne réécrit pas les fichiers : il ajoute des fichiers de suppression
-- content : 0 = données, 1 = suppressions par position, 2 = suppressions par égalité
SELECT content, count(*) AS fichiers, sum(record_count) AS lignes
FROM iceberg.demo."vaccinations$files"
GROUP BY content;
```

> 🗣️ *« Le DELETE n'a réécrit aucun fichier de données. Il a ajouté une liste des lignes à ignorer, les lignes `content = 1`. C'est rapide à écrire ; on fera le ménage dans la partie 6. »*

```sql

-- MERGE : met à jour ce qui existe, insère ce qui manque (synchronisation d'une source)
MERGE INTO iceberg.demo.vaccinations AS t
USING (VALUES (11, 'rattrapé'), (999999, 'nouveau')) AS s(vaccination_id, statut)
ON t.vaccination_id = s.vaccination_id
WHEN MATCHED THEN UPDATE SET statut = s.statut
WHEN NOT MATCHED THEN INSERT (vaccination_id, statut) VALUES (s.vaccination_id, s.statut);

SELECT statut, count(*) FROM iceberg.demo.vaccinations GROUP BY statut;
```

**À montrer** : ensuite, dans le navigateur de fichiers SeaweedFS, *warehouse → demo → vaccinations-… →* les dossiers `data/` (fichiers Parquet) et `metadata/` (fichiers JSON et Avro qui décrivent chaque version).

> 🗣️ *« Ce sont de vrais fichiers Parquet dans SeaweedFS, et pourtant on fait des UPDATE, des DELETE et des MERGE, avec des transactions. C'est ce qui fait d'Iceberg une vraie table, et pas un simple dossier de fichiers. Le MERGE, c'est exactement ce qu'il faut pour synchroniser une source comme DHIS2 sans créer de doublons. »*

### 2 bis. Écritures simultanées (2 min)

Dans le terminal 2, lance **4 insertions en même temps**, depuis 4 sessions Trino différentes :

```bash
for i in 1 2 3 4; do
  docker exec trino trino --execute \
    "INSERT INTO iceberg.demo.vaccinations (vaccination_id, statut) VALUES (${i}000000, 'parallele')" &
done; wait
```

Puis, dans le client Trino :

```sql
SELECT count(*) FROM iceberg.demo.vaccinations WHERE statut = 'parallele';   -- 4 : aucune écriture perdue

SELECT committed_at, operation, summary['added-records'] AS ajoutees
FROM iceberg.demo."vaccinations$snapshots"
ORDER BY committed_at DESC
LIMIT 4;                                                                     -- 4 versions « append »
```

> 🗣️ *« Il n'y a aucun verrou. Chaque écrivain prépare sa version, puis demande au catalogue de valider. Si un autre est passé juste avant, il vérifie qu'il n'y a pas de conflit et réessaie. Résultat : quatre versions successives et aucune ligne perdue. C'est ce qui permet à Airflow et à dbt d'écrire en même temps. »*

### 3. Voyager dans le temps (6 min)

Chaque écriture des parties 2 et 2 bis a créé une **version** de la table, appelée snapshot.

```sql
-- L'historique des versions
SELECT snapshot_id, committed_at, operation,
       summary['added-records']   AS ajoutees,
       summary['deleted-records'] AS supprimees
FROM iceberg.demo."vaccinations$snapshots"
ORDER BY committed_at;
```

Note le `snapshot_id` de la **première** ligne : c'est l'état juste après le `CREATE TABLE AS`, avant toute modification.

```sql
-- Lire la table telle qu'elle était à la 1re version
SELECT count(*) FROM iceberg.demo.vaccinations FOR VERSION AS OF <id_du_1er_snapshot>;    -- 15 000

-- ou à une date précise (prendre une heure entre deux committed_at)
SELECT count(*) FROM iceberg.demo.vaccinations
FOR TIMESTAMP AS OF TIMESTAMP '2026-11-12 10:00:00 UTC';

-- Qu'est-ce qui a changé depuis la 1re version ? (piste d'audit)
SELECT _change_type, count(*) AS lignes
FROM TABLE(iceberg.system.table_changes(
    schema_name       => 'demo',
    table_name        => 'vaccinations',
    start_snapshot_id => <id_du_1er_snapshot>,     -- exclu
    end_snapshot_id   => <id_du_dernier_snapshot>))
GROUP BY _change_type;
```

**À tester pendant la répétition.** `table_changes` existe dans Trino 484. Mais selon la version, il peut refuser les versions qui contiennent des `UPDATE` ou des `DELETE`, ou ne restituer que les insertions. Dans ce cas, prends comme intervalle les 4 insertions de la partie 2 bis : la fonction renvoie alors 4 lignes `insert`. Si elle échoue quand même, saute ce bloc.

```sql
-- Annuler toutes les modifications : revenir à la 1re version
ALTER TABLE iceberg.demo.vaccinations EXECUTE rollback_to_snapshot(<id_du_1er_snapshot>);
SELECT count(*) FROM iceberg.demo.vaccinations;                         -- de nouveau 15 000
```

Si `rollback_to_snapshot` est refusé sur ta version de Trino, utilise l'ancienne syntaxe : `CALL iceberg.system.rollback_to_snapshot('demo', 'vaccinations', <id>)`.

> 🗣️ *« Une erreur de chargement ? On relit l'état d'hier, ou on revient en arrière en une commande, sans restaurer de sauvegarde. Pour des données de santé, c'est aussi une piste d'audit : on sait ce qui a changé, et quand. »*

### 3 bis. Figer une version avec un tag (2 min)

Un **tag** donne un nom permanent à une version, par exemple la clôture d'une année. Trino sait lire les tags, mais pas les créer : on passe par **PyIceberg**, la bibliothèque Python qu'utilise Airflow.

Dans le terminal 2, crée le tag `cloture_2025` sur la version actuelle, avec un conteneur Python temporaire :

```bash
docker run --rm python:3.12-slim sh -c 'pip install -q --root-user-action=ignore "pyiceberg[pyarrow]" && python -c "
from pyiceberg.catalog import load_catalog
cat = load_catalog(\"lk\", type=\"rest\", uri=\"http://host.docker.internal:8181/catalog\", warehouse=\"warehouse\")
t = cat.load_table(\"demo.vaccinations\")
t.manage_snapshots().create_tag(t.current_snapshot().snapshot_id, \"cloture_2025\").commit()
print(\"tag cloture_2025 ->\", t.current_snapshot().snapshot_id)
"'
```

Puis, dans le client Trino :

```sql
SELECT * FROM iceberg.demo."vaccinations$refs";                          -- main (branche) et cloture_2025 (tag)

SELECT count(*) FROM iceberg.demo.vaccinations FOR VERSION AS OF 'cloture_2025';
```

**À montrer** : le tag apparaît aussi dans l'interface de Lakekeeper (onglet 4).

> 🗣️ *« Le tag fige cette version. Les autres versions finiront par être supprimées par l'entretien de la partie 6, mais celle-ci restera. C'est idéal pour un rapport annuel qu'il faut pouvoir reproduire à l'identique. Et la table a été modifiée par Python, puis relue par Trino : c'est le format ouvert. »*

Le tag est créé sans lire aucun fichier de données, donc PyIceberg n'a pas besoin des identifiants S3. La connexion du conteneur à Lakekeeper et l'ouverture d'une table ont été vérifiées le 19/11/2026. `pip install` prend environ 30 secondes et demande le réseau : lance la commande pendant que tu parles, ou saute cette partie si le réseau manque.

### 4. Faire évoluer une table sans la casser (6 min)

```sql
-- Ajouter une colonne : instantané, aucun fichier réécrit
ALTER TABLE iceberg.demo.vaccinations ADD COLUMN lot_vaccin varchar;
SELECT vaccination_id, vaccin, lot_vaccin FROM iceberg.demo.vaccinations LIMIT 5;   -- NULL pour l'existant

-- Renommer : aucun fichier réécrit, et les anciens fichiers restent lisibles
ALTER TABLE iceberg.demo.vaccinations RENAME COLUMN statut TO statut_dose;
SELECT statut_dose, count(*) FROM iceberg.demo.vaccinations GROUP BY 1;
```

> 🗣️ *« Les anciens fichiers Parquet contiennent toujours une colonne `statut`. Pourtant la lecture fonctionne : Iceberg ne suit pas les colonnes par leur nom, mais par un identifiant. »*

La preuve par l'absurde : supprimer une colonne, puis en recréer une du même nom.

```sql
UPDATE iceberg.demo.vaccinations SET lot_vaccin = 'LOT-A' WHERE vaccination_id <= 5;
ALTER TABLE iceberg.demo.vaccinations DROP COLUMN lot_vaccin;
ALTER TABLE iceberg.demo.vaccinations ADD COLUMN lot_vaccin varchar;

SELECT vaccination_id, lot_vaccin FROM iceberg.demo.vaccinations WHERE vaccination_id <= 5;   -- NULL
```

> 🗣️ *« Avec un simple dossier Parquet, la nouvelle colonne relirait les anciennes valeurs `LOT-A`. Ici, elle a un nouvel identifiant : c'est une vraie nouvelle colonne, vide. Pas de données fantômes. »*

Changer le partitionnement, puis insérer une ligne :

```sql
-- Les nouvelles données suivront le nouveau découpage : par mois ET par vaccin
ALTER TABLE iceberg.demo.vaccinations
SET PROPERTIES partitioning = ARRAY['month(date_vaccination)', 'vaccin'];

SHOW CREATE TABLE iceberg.demo.vaccinations;

INSERT INTO iceberg.demo.vaccinations (vaccination_id, vaccin, date_vaccination, statut_dose)
VALUES (2000001, 'BCG', DATE '2026-11-19', 'nouveau');

-- Les deux découpages coexistent : vaccin = NULL pour les anciens fichiers, renseigné pour le nouveau
SELECT partition, record_count AS lignes, file_count AS fichiers
FROM iceberg.demo."vaccinations$partitions"
ORDER BY partition.date_vaccination_month DESC
LIMIT 5;
```

> 🗣️ *« Le schéma et le partitionnement évoluent sans recopier les données et sans casser les anciennes versions. Les anciens fichiers gardent leur découpage, les nouveaux suivent le nouveau, et les requêtes n'y voient aucune différence. Le jour où DHIS2 ajoute ou renomme un champ, le data lake suit. »*

### 5. Fédération : une requête sur deux systèmes (5 min)

**Prérequis** : ClickHouse tourne, et la vérification du [point 2.2](#22-vérifier-que-trino-voit-ses-sources) passe.

**a) Croiser le data lake et l'entrepôt dans une seule requête**

```sql
-- Vaccinations (Iceberg, dans SeaweedFS) × établissements (ClickHouse)
SELECT e.region, v.vaccin, count(*) AS doses
FROM iceberg.sante.vaccinations AS v
JOIN clickhouse.sante.etablissements AS e ON e.etablissement_id = v.etablissement_id
GROUP BY e.region, v.vaccin
ORDER BY e.region, doses DESC;
```

> 🗣️ *« Les vaccinations sont dans le data lake, les établissements dans ClickHouse. Une seule requête suffit, sans rien copier au préalable. »*

**b) Trino délègue le calcul à la source quand c'est possible**

```sql
EXPLAIN
SELECT diagnostic, count(*) FROM clickhouse.sante.consultations GROUP BY diagnostic;
```

**À montrer** : dans le plan, l'agrégation apparaît **dans** le parcours de la table ClickHouse (« pushdown »). ClickHouse fait le calcul, et Trino ne reçoit que quelques lignes de résultat.

**c) Déplacer des données d'un système à l'autre**

```sql
-- Un agrégat calculé dans ClickHouse devient une table Iceberg
CREATE TABLE iceberg.demo.cas_mensuels AS
SELECT date_trunc('month', date_consultation) AS mois, diagnostic, count(*) AS cas
FROM clickhouse.sante.consultations
GROUP BY 1, 2;

SELECT * FROM iceberg.demo.cas_mensuels ORDER BY mois DESC, cas DESC LIMIT 10;
```

Puis, **dans CH-UI**, montre que ClickHouse voit immédiatement cette nouvelle table Iceberg par son catalogue :

```sql
SELECT * FROM lake.`demo.cas_mensuels` ORDER BY mois DESC LIMIT 10;
```

> 🗣️ *« La boucle est bouclée : Trino écrit dans le data lake, et ClickHouse relit le data lake. Les deux partagent les mêmes données ouvertes, au format Iceberg. »*

### 6. Entretien du data lake (3 min)

```sql
-- Les petits fichiers et les fichiers de suppression s'accumulent au fil des écritures
SELECT content, count(*) AS fichiers, sum(record_count) AS lignes
FROM iceberg.demo."vaccinations$files"
GROUP BY content;

-- Compaction : fusionner les petits fichiers et appliquer les suppressions
ALTER TABLE iceberg.demo.vaccinations EXECUTE optimize;

SELECT content, count(*) AS fichiers
FROM iceberg.demo."vaccinations$files"
GROUP BY content;                                      -- plus de fichiers content = 1

-- Supprimer les anciennes versions et les fichiers orphelins
-- (7 jours minimum, seuil imposé par défaut par Trino)
ALTER TABLE iceberg.demo.vaccinations EXECUTE expire_snapshots(retention_threshold => '7d');
ALTER TABLE iceberg.demo.vaccinations EXECUTE remove_orphan_files(retention_threshold => '7d');
```

**À montrer** : le nombre de fichiers avant et après `optimize`, et la disparition des fichiers de suppression. Ceux qui restent viennent de l'`UPDATE` de la partie 4, car le retour arrière de la partie 3 a retiré ceux de la partie 2.

> 🗣️ *« Comme une base de données, un data lake s'entretient. Ces commandes se planifient dans Airflow, chaque nuit, et accélèrent tous les moteurs : Trino, ClickHouse ou Spark. Les versions marquées d'un tag, comme `cloture_2025`, sont protégées de l'expiration. »*

### Bonus. Trier les données pour lire moins (2 min)

Le partitionnement découpe les données en dossiers. Le **tri** va plus loin : à l'intérieur de chaque fichier, les lignes sont rangées dans l'ordre d'une colonne. Les statistiques min/max de chaque fichier deviennent alors très sélectives, et Trino peut ignorer des fichiers entiers.

```sql
CREATE TABLE iceberg.demo.vacc_triees
WITH (partitioning = ARRAY['month(date_vaccination)'], sorted_by = ARRAY['etablissement_id'])
AS SELECT * FROM iceberg.sante.vaccinations;

-- Même requête, sur la table triée puis sur la table d'origine
EXPLAIN ANALYZE SELECT count(*) FROM iceberg.demo.vacc_triees     WHERE etablissement_id = 7;
EXPLAIN ANALYZE SELECT count(*) FROM iceberg.sante.vaccinations    WHERE etablissement_id = 7;
```

**À montrer** : dans la ligne `TableScan` de chaque plan, comparer `Input` (lignes et octets lus).

**À tester pendant la répétition.** Avec seulement 15 000 lignes, un fichier par mois, l'écart peut être faible : c'est sur des millions de lignes que le tri fait la différence. Si l'écart n'est pas visible, présente simplement le principe.

> 🗣️ *« On range les lignes par établissement. Une requête sur un établissement ne lit plus que les morceaux de fichiers où il se trouve. »*

---

## 5. Conclusion

### Trino et ClickHouse : complémentaires

|                | Trino                                                                                     | ClickHouse                                              |
| -------------- | ----------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| Rôle          | Moteur SQL **fédéré**, sans stockage                                             | **Entrepôt** analytique avec son propre stockage |
| Point fort     | Interroge **et écrit** toutes les sources, gère Iceberg (ACID, versions, schéma) | Vitesse sur des milliards de lignes, temps réel        |
| Dans le projet | dbt, transformations, maintenance du lac, requêtes multi-sources                         | Tableaux de bord Superset, alertes                      |

> 🗣️ *« Trino organise et transforme le data lake. ClickHouse sert les tableaux de bord à toute vitesse. Les deux partagent les mêmes données ouvertes, au format Iceberg. »*

### Les cinq messages à retenir

1. **Un seul SQL** pour toutes les sources : data lake, entrepôt, moteur de recherche.
2. **Un data lake transactionnel** : `UPDATE`, `DELETE` et `MERGE` sur des fichiers Parquet, et des écritures simultanées sans verrou, arbitrées par le catalogue Lakekeeper.
3. **Les versions** : relire le passé, voir ce qui a changé, figer une version avec un tag, revenir en arrière en une commande.
4. **L'évolution** : ajouter, renommer, supprimer des colonnes et changer le partitionnement sans recopier les données.
5. **La fédération** : croiser et déplacer les données entre systèmes, dans une seule requête.

### Questions fréquentes

| Question                            | Réponse                                                                                                                                                    |
| ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Pourquoi pas seulement ClickHouse ? | ClickHouse lit Iceberg, mais n'y écrit pas. Trino gère tout le cycle de vie du data lake, et sert de moteur à dbt.                                       |
| Pourquoi pas seulement Trino ?      | Trino relit les fichiers dans SeaweedFS à chaque requête. Pour des tableaux de bord interactifs, ClickHouse avec son stockage local est bien plus rapide. |
| Trino est-il rapide ?               | Oui pour des requêtes analytiques sur de gros volumes, surtout réparties sur plusieurs machines. Il demande en revanche beaucoup de mémoire (une JVM).   |
| Où tourne dbt ?                    | dbt génère du SQL et l'exécute sur Trino (`dbt-trino`), qui écrit les résultats dans Iceberg.                                                        |

---

## 6. Plan B

| Problème pendant la démonstration                       | Solution de repli                                                                                                |
| --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| La partie 5 échoue (`Connection refused … 8124`)      | ClickHouse est arrêté : passe à la partie 6, et montre la fédération par une capture d'écran.              |
| Trino est lent ou ne répond plus                         | Il manque de mémoire (limite de 3 Go) : `docker restart trino`, puis attends le statut `healthy`.           |
| `rollback_to_snapshot` est refusé                      | Utilise `CALL iceberg.system.rollback_to_snapshot('demo', 'vaccinations', <id>)`.                              |
| `CREATE TABLE … already exists`                        | La remise à zéro n'a pas été faite : lance la [section 7](#7-remise-à-zéro).                                |
| `table_changes` est refusé (partie 3)                  | Saute ce bloc. Le message reste : `$snapshots` montre déjà ce qui a changé et quand.                        |
| La création du tag échoue (partie 3 bis)                | Pas de réseau pour `pip install` : montre la table `$refs` (branche `main`) et explique le principe.      |
| Le catalogue ne répond plus (`Cannot obtain metadata`) | `cd ../dataLake && docker compose ps` : `lakekeeper` doit être `healthy`, sinon `docker compose up -d`. |
| Pas de réseau ou de projecteur                           | Utilise des captures d'écran de chaque partie, préparées pendant la répétition.                             |

---

## 7. Remise à zéro

À lancer après chaque répétition, et après la présentation. Seul le schéma `demo` est supprimé ; les tables `iceberg.sante.*` ne sont pas touchées.

```sql
DROP TABLE IF EXISTS iceberg.demo.vaccinations;      -- supprime aussi le tag cloture_2025
DROP TABLE IF EXISTS iceberg.demo.cas_mensuels;
DROP TABLE IF EXISTS iceberg.demo.vacc_triees;
DROP SCHEMA IF EXISTS iceberg.demo;
```

Vérifie ensuite que `SHOW SCHEMAS FROM iceberg` ne liste plus `demo`.

---

## 8. Dépannage

| Symptôme                                                                                                                                       | Cause                                                                            | Solution                                                                                                                       |
| ----------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ |
| `No such container: trino`                                                                                                                    | La commande `docker` vise le moteur Docker natif                               | `docker context use desktop-linux` (et `unset DOCKER_HOST` si l'avertissement apparaît)                                   |
| `Connect to http://host.docker.internal:8124 failed: Connection refused`                                                                      | ClickHouse n'est pas démarré                                                   | `docker ps --filter name=clickhouse` ; s'il est arrêté : `cd clickhouse && docker compose up -d`                         |
| ClickHouse affiche `Restarting` en boucle, avec `Failed to merge config with '…/users.d/default-user.xml'` dans `docker logs clickhouse` | Le fichier de configuration a été vidé par un arrêt brutal de Docker Desktop | `cd clickhouse && docker compose up -d --force-recreate clickhouse` (les données sont dans les volumes et sont conservées) |
| `Connect to https://host.docker.internal:9200 failed`                                                                                         | OpenSearch n'est pas démarré                                                   | Normal : le catalogue `opensearch` est hors démonstration                                                                   |
| `Schema 'demo' does not exist`                                                                                                                | La partie 2 n'a pas commencé par `CREATE SCHEMA`                              | `CREATE SCHEMA IF NOT EXISTS iceberg.demo;`                                                                                  |
| `Retention specified (…) is shorter than the minimum retention`                                                                              | `expire_snapshots` refuse un seuil de moins de 7 jours                         | Garder `'7d'`, ou augmenter `iceberg.expire-snapshots.min-retention` dans `iceberg.properties`                           |
| `Table cannot have empty namespace` dans CH-UI                                                                                                | La table Iceberg est appelée sans son namespace                                 | Écrire ``lake.`demo.cas_mensuels` ``                                                                                          |
| `A warehouse 's3://warehouse/' does not exist`                                                                                                | `iceberg.properties` donne l'adresse S3 au lieu du nom du warehouse            | `iceberg.rest-catalog.warehouse=warehouse`, puis `docker compose restart trino`                                            |
| `Location does not exist: s3://warehouse/.../metadata.json`                                                                                   | Le catalogue pointe vers un fichier absent de SeaweedFS                          | Voir [../dataLake/ICEBERG.md](../dataLake/ICEBERG.md#14-dépannage)                                                             |
| `Connection refused` sur `localhost:8080` juste après un redémarrage de Trino                                                             | Trino n'a pas fini de démarrer                                                  | Attendre que `docker compose ps` affiche `(healthy)`                                                                       |
| La commande `curl` du pointeur (partie 2) n'affiche rien                                                                                      | La table n'existe pas encore, ou `P` est vide                                  | Relancer la ligne `P=$(...)`, et vérifier `SHOW TABLES FROM iceberg.demo`                                                 |
