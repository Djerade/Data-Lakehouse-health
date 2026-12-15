# Démonstration ClickHouse : surveillance du paludisme au Togo

Ce document est le guide complet de la démonstration. Il contient la préparation, le déroulé, toutes les requêtes à lancer, les messages à faire passer et les solutions de repli.

**Scénario fil rouge.** Le ministère de la Santé veut suivre le paludisme **en temps réel** dans les 6 régions du Togo, sur des **dizaines de millions de consultations**, et chaque équipe régionale ne doit voir **que ses propres données**.

**Les 5 thèmes présentés**

1. La vitesse
2. Le stockage en colonnes et la compression
3. L'alerte épidémique en direct
4. Les droits par ligne
5. L'ouverture vers les formats et le data lake

**Durée.** Environ 30 minutes, questions comprises.

**Données.** Toutes les données sont **fictives** : établissements, patients et consultations sont générés par `donnees_sante.sql` et `demo_perf.sql`. Seuls les noms de régions et de districts sont réels.

**Sommaire**

1. [Environnement](#1-environnement)
2. [Préparation, la veille](#2-préparation-la-veille)
3. [Déroulé](#3-déroulé)
4. [Les démonstrations](#4-les-démonstrations)
5. [Conclusion](#5-conclusion)
6. [Plan B](#6-plan-b)
7. [Remise à zéro entre deux répétitions](#7-remise-à-zéro-entre-deux-répétitions)
8. [Nettoyage après la présentation](#8-nettoyage-après-la-présentation)
9. [Dépannage](#9-dépannage)
10. [Annexe : démonstrations complémentaires](#10-annexe--démonstrations-complémentaires)

---

## 1. Environnement

### Architecture

```text
Sources (DHIS2, SENAITE, mSupply, OpenLMIS…)
        │  Airflow (extraction quotidienne)
        ▼
MinIO (JSON brut) ──► Iceberg (data lake, Parquet) ──► Trino / dbt (transformations)
                              │
                              │  copie rafraîchie (vue matérialisée)
                              ▼
                     ClickHouse (entrepôt analytique) ──► Superset · CH-UI
```

- **Iceberg** est le stockage de référence : ouvert et bon marché.
- **ClickHouse** apporte la vitesse aux tableaux de bord.

### Services

Tout tourne dans **Docker Desktop** (contexte Docker `desktop-linux`).

| Service                | Adresse                             | Identifiants                                           |
| ---------------------- | ----------------------------------- | ------------------------------------------------------ |
| ClickHouse 25.8 (HTTP) | http://localhost:8124               | `default` / `clickhouse`                           |
| CH-UI                  | http://localhost:3488               | identifiants ClickHouse (`default` / `clickhouse`) |
| chouse-ui              | http://localhost:5521               | compte défini à l'installation                       |
| Superset               | http://localhost:8089               | `admin` / `admin`                                  |
| Console MinIO          | http://localhost:9011               | `minioadmin` / `minioadmin`                        |
| Catalogue Iceberg REST | http://localhost:8181/v1/namespaces | (pas d'authentification)                               |

Entre conteneurs, on utilise les noms de service : `clickhouse:8123`, `minio:9000`, `iceberg-rest:8181`.

### Comptes ClickHouse

| Utilisateur         | Mot de passe   | Droits                                                                                          |
| ------------------- | -------------- | ----------------------------------------------------------------------------------------------- |
| `default`         | `clickhouse` | Administrateur : voit et modifie tout. C'est aussi le compte de Superset et des interfaces web. |
| `medecin_kara`    | `kara123`    | Lecture seule de la base `sante`, uniquement les données de la région **Kara**        |
| `medecin_savanes` | `savanes123` | Lecture seule de la base `sante`, uniquement les données de la région **Savanes**     |

Pour se connecter avec l'un de ces comptes :

- **dans CH-UI** (http://localhost:3488) : avec l'utilisateur et le mot de passe. Utilise une **fenêtre privée** pour garder la session `default` ouverte à côté ;
- **dans le terminal** : `docker exec -it clickhouse clickhouse-client --user medecin_kara --password kara123`.

Les comptes médecins ne voient que leur région dans `consultations_50m` et `cas_par_jour` **seulement après le point [2.4](#24-étendre-les-droits-par-ligne-aux-tables-de-la-démonstration)**.

### Objets utilisés

| Objet                                       | Contenu                                                                                                          |
| ------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| `sante.etablissements`                    | 200 établissements (CHU, CHR, CHP, CMS, USP) dans 6 régions et 23 districts                                    |
| `sante.consultations`                     | environ 367 000 consultations sur 2 ans, avec un paludisme saisonnier                                            |
| `sante.consultations_50m`                 | **50 millions** de consultations, pour les mesures de performance                                          |
| `sante.cas_par_jour`                      | agrégats (jour × établissement × diagnostic), alimentés par la vue matérialisée `sante.mv_cas_par_jour` |
| `sante.dict_etablissements`               | dictionnaire en mémoire : `nom`, `type`, `region`, `district`                                           |
| `lake`                                    | base `DataLakeCatalog` qui donne accès aux tables Iceberg, par exemple ``lake.`sante.analyses_labo` ``         |
| `entrepot.analyses_labo`                  | copie MergeTree de la table Iceberg, rafraîchie toutes les heures                                               |
| `medecin_kara`, `medecin_savanes`       | utilisateurs limités à leur région par des droits par ligne (voir [Comptes ClickHouse](#comptes-clickhouse))   |
| Superset : **Paludisme – optimisé** | tableau de bord sur `cas_par_jour` : http://localhost:8089/superset/dashboard/paludisme-optimise/              |

### Raccourci pour le terminal

Toutes les commandes du document supposent que ta commande `docker` vise Docker Desktop, et que la fonction `ch` est définie :

```bash
docker context use desktop-linux
ch() { docker exec -i clickhouse clickhouse-client --password clickhouse "$@"; }
```

Pour que la fonction `ch` existe dans tous les terminaux, ajoute-la une fois à `~/.bashrc` :

```bash
echo 'ch() { docker exec -i clickhouse clickhouse-client --password clickhouse "$@"; }' >> ~/.bashrc
source ~/.bashrc
```

---

## 2. Préparation, la veille

### 2.1 Mémoire de Docker Desktop

C'est **indispensable**. Avec 6 Go, la machine virtuelle de Docker Desktop sature, et ClickHouse redémarre pendant les requêtes lourdes.

- Dans Docker Desktop, va dans **Settings → Resources**.
- Règle **Memory** sur au moins **10 Go** et **Swap** sur 2 Go.
- Clique sur **Apply & restart**.
- Arrête les piles inutiles pendant la démonstration, comme Alfresco ou Frappe :

```bash
docker stop alfresco alfresco-share alfresco-postgres alfresco-activemq \
  frappe-frontend frappe-backend frappe-worker frappe-scheduler frappe-websocket frappe-redis frappe-mariadb
```

### 2.2 Démarrer les services

```bash
cd ~/Documents/GitHub/ariflow+dbt
(cd dataLake   && docker compose up -d)     # en premier : crée le réseau datalake_default
(cd clickhouse && docker compose up -d)
(cd superset   && docker compose up -d)
docker ps --format '{{.Names}}\t{{.Status}}' | grep -E 'clickhouse|superset|ch-ui|chouse|minio|iceberg'
```

### 2.3 Vérifier les données

```bash
ch -q "
SELECT 'consultations_50m', count() FROM sante.consultations_50m
UNION ALL SELECT 'cas_par_jour (somme nb)', sum(nb) FROM sante.cas_par_jour
UNION ALL SELECT 'Iceberg analyses_labo', count() FROM lake.\`sante.analyses_labo\`"
```

Si une table manque, lance les scripts de génération. `demo_perf.sql` crée `consultations_50m`, `cas_par_jour`, la vue matérialisée et le dictionnaire enrichi.

```bash
cd ~/Documents/GitHub/ariflow+dbt/clickhouse
ch --multiquery < donnees_sante.sql     # environ 15 s
ch --multiquery < demo_perf.sql         # environ 1 à 2 min (50 millions de lignes)
```

### 2.4 Étendre les droits par ligne aux tables de la démonstration

C'est **obligatoire** pour la partie 4. ClickHouse applique les règles **table par table** : une table qui n'est citée dans aucune règle reste visible en entier par tout utilisateur qui a le droit de la lire. **Sans cette étape, `medecin_kara` voit les 6 régions dans `consultations_50m`**, même s'il est bien connecté avec son compte.

Lance ce script **une fois, connecté en `default`**. Il met en place tout le cloisonnement et peut être relancé sans risque : `OR REPLACE` remplace les règles existantes au lieu de les dupliquer.

```sql
-- =====================================================================
-- PRÉPARATION DES DROITS PAR LIGNE  (connecté en : default)
-- =====================================================================

-- 1. Un RÔLE regroupe les droits communs à tous les médecins :
--    lecture seule de la base sante + droit d'utiliser le dictionnaire
--    (qui traduit un etablissement_id en région).
CREATE ROLE IF NOT EXISTS lecteur_sante;
GRANT SELECT  ON sante.*                    TO lecteur_sante;
GRANT dictGet ON sante.dict_etablissements  TO lecteur_sante;

-- 2. Deux UTILISATEURS, un par région, qui reçoivent ce rôle.
CREATE USER IF NOT EXISTS medecin_kara    IDENTIFIED BY 'kara123'    DEFAULT ROLE lecteur_sante;
CREATE USER IF NOT EXISTS medecin_savanes IDENTIFIED BY 'savanes123' DEFAULT ROLE lecteur_sante;
GRANT lecteur_sante TO medecin_kara, medecin_savanes;

-- 3. Les RÈGLES DE LIGNES (row policies) : un filtre WHERE invisible,
--    ajouté automatiquement par ClickHouse à TOUTES les requêtes de l'utilisateur.
--    ⚠️ Une règle ne protège QUE les tables listées après ON.

-- 3a. L'administrateur voit tout. INDISPENSABLE : dès qu'une table a une règle,
--     un utilisateur sans règle sur cette table ne voit plus rien
--     (Superset et CH-UI utilisent le compte default).
CREATE ROW POLICY OR REPLACE admin_tout
    ON sante.etablissements, sante.patients, sante.consultations, sante.vaccinations,
       sante.stocks, sante.consultations_50m, sante.cas_par_jour
    USING 1
    TO default;

-- 3b. Le médecin de Kara ne voit que les lignes dont l'établissement est à Kara.
CREATE ROW POLICY OR REPLACE region_kara
    ON sante.etablissements, sante.patients, sante.consultations, sante.vaccinations,
       sante.stocks, sante.consultations_50m, sante.cas_par_jour
    USING dictGet('sante.dict_etablissements', 'region', etablissement_id) = 'Kara'
    TO medecin_kara;

-- 3c. Idem pour les Savanes.
CREATE ROW POLICY OR REPLACE region_savanes
    ON sante.etablissements, sante.patients, sante.consultations, sante.vaccinations,
       sante.stocks, sante.consultations_50m, sante.cas_par_jour
    USING dictGet('sante.dict_etablissements', 'region', etablissement_id) = 'Savanes'
    TO medecin_savanes;

-- 4. Vérification : chaque table doit avoir ses 3 règles.
SELECT table, groupArray(short_name) AS regles
FROM system.row_policies
WHERE database = 'sante'
GROUP BY table ORDER BY table;
```

**Résultat attendu de la vérification** : 7 tables, chacune avec `admin_tout`, `region_kara` et `region_savanes`. Si `consultations_50m` et `cas_par_jour` n'apparaissent pas, la partie 4 ne fonctionnera pas.

**Vérification finale dans le terminal :**

```bash
docker exec -i clickhouse clickhouse-client --user medecin_kara --password kara123 -q "
SELECT dictGet('sante.dict_etablissements','region',etablissement_id) AS region, count()
FROM sante.consultations_50m GROUP BY region"
```

Si cette commande affiche **une seule ligne `Kara`**, la démonstration fonctionnera.

### 2.5 Créer la copie Iceberg → MergeTree (partie 5)

```sql
CREATE DATABASE IF NOT EXISTS entrepot;

CREATE TABLE IF NOT EXISTS entrepot.analyses_labo
ENGINE = MergeTree
ORDER BY (etablissement_id, date_analyse)
SETTINGS allow_nullable_key = 1                  -- les colonnes venant d'Iceberg sont Nullable
EMPTY AS SELECT * FROM lake.`sante.analyses_labo`;

CREATE MATERIALIZED VIEW IF NOT EXISTS entrepot.mv_analyses_labo
REFRESH EVERY 1 HOUR
TO entrepot.analyses_labo
AS SELECT * FROM lake.`sante.analyses_labo`;

SYSTEM REFRESH VIEW entrepot.mv_analyses_labo;
SYSTEM WAIT VIEW entrepot.mv_analyses_labo;
SELECT count() FROM entrepot.analyses_labo;      -- 15 000
```

### 2.6 Superset

- **Le tableau de bord.** **Paludisme – optimisé** est déjà créé. Sur un autre Superset, importe [../superset/dashboards/paludisme_dashboards.zip](../superset/dashboards/paludisme_dashboards.zip) depuis **Dashboards → Import**, avec le mot de passe ClickHouse `clickhouse`.
- **L'exécution asynchrone.** Va dans **Settings → Database Connections → ✏️ → Advanced → SQL Lab** et vérifie que **Asynchronous query execution** est décoché. Sans worker Celery, cette option provoque l'erreur 1035.

### 2.7 Postes de travail le jour J

- **Onglet 1** : CH-UI connecté en `default`, avec les requêtes de chaque partie enregistrées (Saved queries).
- **Onglet 2** : une **fenêtre privée** avec CH-UI connecté en `medecin_kara` / `kara123`.
- **Onglet 3** : Superset sur **Paludisme – optimisé**.
- **Onglet 4** : la console MinIO (http://localhost:9011).
- **Terminal** : la fonction `ch` définie, et le texte agrandi (Ctrl +).

### 2.8 La requête de mesure

Enregistre-la dans CH-UI. Relance-la après chaque requête montrée pour afficher le temps, les lignes lues et les octets lus :

```sql
SYSTEM FLUSH LOGS;
SELECT query_duration_ms AS ms,
       formatReadableQuantity(read_rows) AS lignes_lues,
       formatReadableSize(read_bytes)    AS octets_lus,
       substring(query, 1, 70)           AS requete
FROM system.query_log
WHERE type = 'QueryFinish' AND event_time > now() - INTERVAL 5 MINUTE
ORDER BY event_time DESC
LIMIT 5;
```

### 2.9 Répétition générale

- Fais une répétition complète **dans les mêmes conditions** que le jour J : même mémoire, mêmes onglets.
- Note chaque chiffre dans le [tableau des mesures](#tableau-des-mesures).
- Remets la base à zéro avec la [section 7](#7-remise-à-zéro-entre-deux-répétitions).
- Lance chaque requête **une fois avant la présentation**, pour que les données soient dans le cache.

---

## 3. Déroulé

| #  | Partie                              | Durée | Outil                            |
| -- | ----------------------------------- | ------ | -------------------------------- |
| 0  | Introduction et architecture        | 2 min  | Schéma                          |
| 1  | La vitesse                          | 6 min  | CH-UI + terminal                 |
| 2  | Stockage en colonnes et compression | 5 min  | CH-UI                            |
| 3  | Alerte épidémique en direct       | 6 min  | Terminal + Superset + CH-UI      |
| 4  | Droits par ligne                    | 5 min  | CH-UI (2 fenêtres)              |
| 5  | Ouverture : formats et data lake    | 5 min  | CH-UI + terminal + console MinIO |
| — | Conclusion et questions             | 3 min  |                                  |

---

## 4. Les démonstrations

Chaque partie indique **ce qu'il faut faire**, **ce qu'il faut montrer** et **la phrase à dire** (🗣️).

### 0. Introduction (2 min)

Présente le schéma de la [section 1](#architecture).

> 🗣️ *« Le ministère veut suivre le paludisme en temps réel, sur des dizaines de millions de consultations, et chaque région ne doit voir que ses données. Voyons comment ClickHouse répond à ces besoins. »*

### 1. La vitesse (6 min)

**a) Une question métier sur 50 millions de lignes**

```sql
SELECT dictGet('sante.dict_etablissements', 'region', etablissement_id) AS region,
       countIf(diagnostic = 'Paludisme') AS cas,
       round(100 * cas / count(), 1) AS pct
FROM sante.consultations_50m
GROUP BY region ORDER BY cas DESC;
```

**À montrer** : le temps affiché sous le résultat.

> 🗣️ *« 50 millions de consultations analysées en moins d'une seconde, sur un PC portable. »*

**b) Pourquoi c'est rapide : l'index**

```sql
EXPLAIN indexes = 1
SELECT count() FROM sante.consultations_50m
WHERE etablissement_id = 42 AND date_consultation >= today() - 30;
```

**À montrer** : les sections **MinMax / Partition** (le mois) et **PrimaryKey** (`etablissement_id`), avec leurs lignes `Granules: x/y`.

> 🗣️ *« ClickHouse saute plus de 99 % des données sans les lire. La clé de tri de la table est la décision la plus importante. »*

**c) La montée en charge : 8 utilisateurs simultanés**, dans le terminal :

```bash
echo "SELECT diagnostic, count() FROM sante.consultations_50m WHERE date_consultation >= today() - 30 GROUP BY diagnostic" \
  | docker exec -i clickhouse clickhouse benchmark --password clickhouse -c 8 -i 100
```

**À montrer** : les **QPS** (requêtes par seconde) et le **p95**, à lire à voix haute.

> 🗣️ *« Chaque requête utilise tous les cœurs, et le serveur tient des dizaines de requêtes par seconde. »*

### 2. Stockage en colonnes et compression (5 min)

**a) Lire seulement les colonnes utiles**

```sql
SELECT count() FROM sante.consultations_50m WHERE diagnostic = 'Paludisme';

SELECT * FROM sante.consultations_50m WHERE diagnostic = 'Paludisme' FORMAT Null;
```

**À montrer** : lance la [requête de mesure](#28-la-requête-de-mesure) et compare les **`octets_lus`** des deux requêtes.

> 🗣️ *« Une base classique lit des lignes entières. ClickHouse ne lit que les colonnes dont la requête a besoin : la première requête lit une colonne, la seconde les lit toutes. »*

**b) La compression**

```sql
-- Toute la table : données brutes et taille sur le disque
SELECT formatReadableSize(sum(data_uncompressed_bytes)) AS brut,
       formatReadableSize(sum(data_compressed_bytes))   AS sur_disque,
       round(sum(data_uncompressed_bytes) / sum(data_compressed_bytes), 1) AS ratio
FROM system.columns
WHERE database = 'sante' AND table = 'consultations_50m';

-- Colonne par colonne
SELECT name, type,
       formatReadableSize(data_compressed_bytes) AS disque,
       round(data_uncompressed_bytes / data_compressed_bytes, 1) AS ratio
FROM system.columns
WHERE database = 'sante' AND table = 'consultations_50m'
ORDER BY data_compressed_bytes DESC;
```

**À montrer** : le ratio global, puis les ratios élevés des colonnes `LowCardinality` (`diagnostic`, `issue`, `tdr_paludisme`).

> 🗣️ *« Chaque colonne est compressée séparément. Les valeurs qui se répètent, comme le diagnostic, se compressent énormément. Moins d'octets sur le disque, c'est aussi moins d'octets à lire à chaque requête. »*

### 3. Alerte épidémique en direct (6 min), le moment fort

**1.** Montre le tableau de bord Superset **Paludisme – optimisé**, puis active **⋯ → Set auto-refresh interval → 10 seconds**. La courbe est normale.

**2.** Dans le terminal, simule une flambée de 20 000 cas à Kara sur les 7 derniers jours :

```bash
ch -q "
INSERT INTO sante.consultations_50m
WITH (SELECT groupArray(etablissement_id) FROM sante.etablissements WHERE region = 'Kara') AS ids
SELECT 920000000 + number, toUInt32(rand(1) % 50000 + 1), ids[rand(2) % length(ids) + 1],
       today() - rand(3) % 7, if(rand(4) % 2, 'F', 'M'), toUInt8(rand(5) % 15),
       'Paludisme', 'positif', 'guéri'
FROM numbers(20000)"
```

**3.** Dans Superset, au rafraîchissement suivant, le Big Number et la courbe de **Kara montent en flèche**.

> 🗣️ *« Les données sont insérées, agrégées automatiquement par la vue matérialisée, et affichées en moins de 10 secondes. Aucun traitement de nuit n'est nécessaire. »*

**4.** Dans CH-UI, lance la requête cch -q "
INSERT INTO sante.consultations_50m
WITH (SELECT groupArray(etablissement_id) FROM sante.etablissements WHERE region = 'Kara') AS ids
SELECT 920000000 + number, toUInt32(rand(1) % 50000 + 1), ids[rand(2) % length(ids) + 1],
       today() - rand(3) % 7, if(rand(4) % 2, 'F', 'M'), toUInt8(rand(5) % 15),
       'Paludisme', 'positif', 'guéri'
FROM numbers(20000)"h -q "
INSERT INTO sante.consultations_50m
WITH (SELECT groupArray(etablissement_id) FROM sante.etablissements WHERE region = 'Kara') AS ids
SELECT 920000000 + number, toUInt32(rand(1) % 50000 + 1), ids[rand(2) % length(ids) + 1],
       today() - rand(3) % 7, if(rand(4) % 2, 'F', 'M'), toUInt8(rand(5) % 15),
       'Paludisme', 'positif', 'guéri'
FROM numbers(20000)"ch -q "
INSERT INTO sante.consultations_50m
WITH (SELECT groupArray(etablissement_id) FROM sante.etablissements WHERE region = 'Kara') AS ids
SELECT 920000000 + number, toUInt32(rand(1) % 50000 + 1), ids[rand(2) % length(ids) + 1],
       today() - rand(3) % 7, if(rand(4) % 2, 'F', 'M'), toUInt8(rand(5) % 15),
       'Paludisme', 'positif', 'guéri'
FROM numbers(20000)"ch -q "
INSERT INTO sante.consultations_50m
WITH (SELECT groupArray(etablissement_id) FROM sante.etablissements WHERE region = 'Kara') AS ids
SELECT 920000000 + number, toUInt32(rand(1) % 50000 + 1), ids[rand(2) % length(ids) + 1],
       today() - rand(3) % 7, if(rand(4) % 2, 'F', 'M'), toUInt8(rand(5) % 15),
       'Paludisme', 'positif', 'guéri'
FROM numbers(20000)"d'alerte. Elle liste les districts où les cas des 7 derniers jours dépassent nettement leur moyenne hebdomadaire :

```sql
SELECT dictGet('sante.dict_etablissements', 'district', etablissement_id) AS district,
       sumIf(nb, jour >= today() - 7) AS cas_7j,
       round(sumIf(nb, jour BETWEEN today() - 35 AND today() - 8) / 4) AS moyenne_hebdo,
       round(cas_7j / nullIf(moyenne_hebdo, 0), 1) AS facteur
FROM sante.cas_par_jour
WHERE diagnostic = 'Paludisme'
GROUP BY district
HAVING facteur > 1.5
ORDER BY facteur DESC;
```

> 🗣️ *« Les districts de Kara ressortent immédiatement. C'est la base d'un système d'alerte précoce. »*

`cas_par_jour` utilise le moteur `SummingMergeTree`, qui fusionne les lignes identiques en arrière-plan. Il faut donc toujours utiliser `sum(nb)`, jamais `count()`.

### 4. Droits par ligne (5 min)

**Prérequis** : le script du point [2.4](#24-étendre-les-droits-par-ligne-aux-tables-de-la-démonstration) a été lancé, et sa vérification finale n'affiche que `Kara`.

Prépare **deux fenêtres CH-UI** côte à côte :

- **la fenêtre normale**, connectée en `default` / `clickhouse` ;
- **une fenêtre privée** (Ctrl+Maj+N), connectée en `medecin_kara` / `kara123`.

#### Étape 1 : qui suis-je ? (dans les deux fenêtres)

```sql
SELECT currentUser() AS utilisateur, currentRoles() AS roles;
```

| Fenêtre     | Résultat attendu                       |
| ------------ | --------------------------------------- |
| default      | `default`, `[]`                     |
| medecin_kara | `medecin_kara`, `['lecteur_sante']` |

> 🗣️ *« J'ai deux sessions : l'administrateur à gauche, le médecin de la région de Kara à droite. »*

#### Étape 2 : la même requête dans les deux fenêtres

```sql
SELECT dictGet('sante.dict_etablissements', 'region', etablissement_id) AS region,
       count() AS consultations
FROM sante.consultations_50m
GROUP BY region
ORDER BY region;
```

| Fenêtre     | Résultat attendu                                                                                     |
| ------------ | ----------------------------------------------------------------------------------------------------- |
| default      | **6 lignes** : Centrale, Grand Lomé, Kara, Maritime, Plateaux, Savanes (environ 8,3 M chacune) |
| medecin_kara | **1 seule ligne** : Kara (environ 8,3 M, flambée de la partie 3 comprise)                      |

> 🗣️ *« Exactement la même requête, sur la même table. L'administrateur voit les 6 régions, le médecin ne voit que Kara. Il n'a rien filtré lui-même : ClickHouse a ajouté le filtre automatiquement. »*

#### Étape 3 : tentative de contournement (fenêtre medecin_kara)

```sql
SELECT count() AS consultations_savanes
FROM sante.consultations_50m
WHERE dictGet('sante.dict_etablissements', 'region', etablissement_id) = 'Savanes';
```

**Résultat attendu** : `0`.

> 🗣️ *« Même en demandant explicitement les Savanes, il obtient zéro. Les autres régions n'existent pas pour lui. »*

#### Étape 4 : tentative de modification (fenêtre medecin_kara)

```sql
INSERT INTO sante.etablissements VALUES (999, 'Faux centre', 'USP', 'Kara', 'Kozah');
```

**Résultat attendu** : une erreur `Code: 497 … Not enough privileges` (`ACCESS_DENIED`).

> 🗣️ *« Et il ne peut rien modifier : son rôle ne donne que la lecture. »*

#### Étape 5 : comment c'est configuré (fenêtre default)

```sql
SHOW ROW POLICIES;
SHOW CREATE ROW POLICY region_kara ON sante.consultations_50m;
SHOW GRANTS FOR medecin_kara;
```

> 🗣️ *« Toute la sécurité tient en une règle par région, stockée dans la base. Que le médecin passe par Superset, CH-UI, Excel ou Python, la règle s'applique toujours, car c'est la base elle-même qui filtre. »*

**Si le médecin voit encore les 6 régions à l'étape 2**, la table n'a pas de règle : relance le script du point 2.4. La connexion n'est pas en cause, puisque l'étape 1 affiche bien `medecin_kara`.

### 5. Ouverture : formats et data lake (5 min)

**a) Un même résultat dans plusieurs formats**, dans le terminal :

```bash
ch -q "SELECT nom, region, district FROM sante.etablissements LIMIT 3 FORMAT JSONEachRow"
ch -q "SELECT nom, region, district FROM sante.etablissements LIMIT 3 FORMAT CSVWithNames"
ch -q "SELECT nom, region, district FROM sante.etablissements LIMIT 3 FORMAT Markdown"
```

> 🗣️ *« Plus de 70 formats en entrée et en sortie : JSON pour les API, CSV pour Excel, Parquet pour le data lake. »*

**b) Écrire du Parquet dans MinIO, puis le relire sans l'importer**

```sql
-- Export vers le data lake
INSERT INTO FUNCTION s3('http://minio:9000/warehouse/exports/consultations.parquet',
                        'minioadmin', 'minioadmin', 'Parquet')
SELECT * FROM sante.consultations
SETTINGS s3_truncate_on_insert = 1;

-- Lecture directe du fichier, sans import
SELECT diagnostic, count() AS cas
FROM s3('http://minio:9000/warehouse/exports/consultations.parquet', 'minioadmin', 'minioadmin')
GROUP BY diagnostic ORDER BY cas DESC;
```

**À montrer** : le fichier `consultations.parquet` dans la **console MinIO**, dans *warehouse → exports*.

**c) Le data lake Iceberg vu comme une base**

```sql
-- Toutes les tables Iceberg, par le catalogue REST
SHOW TABLES FROM lake;

-- La même requête sur Iceberg (dans MinIO), puis sur la copie MergeTree
SELECT examen, count() FROM lake.`sante.analyses_labo` GROUP BY examen ORDER BY 2 DESC;
SELECT examen, count() FROM entrepot.analyses_labo     GROUP BY examen ORDER BY 2 DESC;

-- Le rafraîchissement automatique de la copie
SELECT view, status, last_success_time, next_refresh_time
FROM system.view_refreshes WHERE database = 'entrepot';
```

**À montrer** : l'écart de temps entre la lecture Iceberg et la lecture MergeTree, puis la planification du rafraîchissement.

> 🗣️ *« ClickHouse lit directement le data lake : Parquet, JSON et Iceberg. Il ne le remplace pas, il le complète. Iceberg reste le stockage de référence, partagé avec Trino et dbt, et ClickHouse en garde une copie rafraîchie pour la vitesse. »*

---

## 5. Conclusion

### Les cinq messages à retenir

1. **Vitesse** : des millions de lignes analysées en moins d'une seconde, sur un matériel modeste.
2. **Efficacité** : stockage en colonnes et forte compression, donc moins de disque et moins de lecture.
3. **Temps réel** : une donnée insérée est immédiatement visible et analysée.
4. **Sécurité** : le cloisonnement par région est garanti par la base elle-même.
5. **Ouverture** : formats standards et intégration au data lake Iceberg.

### Tableau des mesures

Remplis-le pendant la répétition générale, puis affiche-le en conclusion.

| Partie          | Mesure                                                | Valeur        |
| --------------- | ----------------------------------------------------- | ------------- |
| 1a. Vitesse     | Temps de la requête sur 50 M de lignes               | ms            |
| 1b. Index       | Granules lus / granules totaux                        | /             |
| 1c. Concurrence | QPS et p95 à 8 clients                               | QPS / ms      |
| 2a. Colonnes    | Octets lus : `count()` contre `SELECT *`          | Mo / Mo       |
| 2b. Compression | Taille brute / taille sur disque (ratio)              | Go / Mo (× ) |
| 3. Temps réel  | Délai entre l'insertion et l'affichage dans Superset | s             |
| 5c. Data lake   | Temps Iceberg contre temps MergeTree                  | ms / ms       |

### Questions fréquentes

| Question                               | Réponse                                                                                                                                                                                    |
| -------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Et les mises à jour ou suppressions ? | ClickHouse est fait pour ajouter des données et les analyser. On corrige avec `ReplacingMergeTree`, des rechargements idempotents par run (comme le DAG Airflow), ou `DROP PARTITION`. |
| Remplace-t-il PostgreSQL ?             | Non. PostgreSQL reste la base des applications (transactions, saisie). ClickHouse sert l'analyse.                                                                                           |
| Remplace-t-il le data lake ?           | Non. Il le complète : il lit Iceberg et accélère les usages interactifs.                                                                                                                 |
| Et Trino ?                             | Trino transforme les données (dbt), entretient les tables Iceberg et croise les sources. ClickHouse sert les tableaux de bord.                                                             |

---

## 6. Plan B

| Problème pendant la démonstration                 | Solution de repli                                                                                        |
| --------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| ClickHouse ne répond plus (`Connection refused`) | Attends 15 à 30 s, il redémarre seul. Pendant ce temps, commente le schéma ou le tableau des mesures. |
| Superset ne rafraîchit pas                         | Clique sur **⋯ → Force refresh**, ou montre la requête d'alerte dans CH-UI.                     |
| CH-UI plante                                        | Utilise chouse-ui (port 5521) ou le terminal (`ch`).                                                   |
| Une requête est lente                              | Elle n'était pas en cache : relance-la. Pense à toutes les lancer une fois avant la présentation.     |
| Pas de réseau ou de projecteur                     | Utilise des captures d'écran de chaque partie, préparées pendant la répétition.                     |

---

## 7. Remise à zéro entre deux répétitions

```sql
-- Retirer la flambée de la partie 3 (identifiants ≥ 900 000 000)
ALTER TABLE sante.consultations_50m DELETE WHERE consultation_id >= 900000000 SETTINGS mutations_sync = 2;

-- Recalculer les agrégats (la suppression ci-dessus ne les met pas à jour)
TRUNCATE TABLE sante.cas_par_jour;
INSERT INTO sante.cas_par_jour
SELECT date_consultation, etablissement_id, diagnostic, count()
FROM sante.consultations_50m
GROUP BY ALL;
```

Dans Superset, désactive le rafraîchissement automatique du tableau de bord.

Le fichier Parquet de la partie 5 n'a pas besoin d'être supprimé : `s3_truncate_on_insert = 1` le remplace à chaque export.

---

## 8. Nettoyage après la présentation

Pour libérer l'espace disque (environ 1 à 2 Go) :

```sql
DROP VIEW  IF EXISTS sante.mv_cas_par_jour;
DROP TABLE IF EXISTS sante.cas_par_jour, sante.consultations_50m;
```

Supprimer ces tables casse les tableaux de bord Superset *brut* et *optimisé*. Pour les retrouver, relance `demo_perf.sql` : les tableaux de bord pointent toujours vers les mêmes noms de tables.

Pour supprimer le fichier Parquet exporté, va dans la console MinIO, dans *warehouse → exports*.

---

## 9. Dépannage

| Symptôme                                                                | Cause                                                                      | Solution                                                                                                                                   |
| ------------------------------------------------------------------------ | -------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `Connection refused (localhost:9000)`, ClickHouse redémarre seul      | La machine virtuelle de Docker Desktop manque de mémoire                  | Monter la mémoire à 10 Go et arrêter les piles inutiles ([2.1](#21-mémoire-de-docker-desktop))                                          |
| `No such container: clickhouse`                                        | La commande `docker` vise l'autre moteur Docker (natif)                  | `docker context use desktop-linux`                                                                                                       |
| `DOCKER_HOST environment variable overrides the active context`        | `~/.bashrc` force le moteur natif avec `export DOCKER_HOST=…`         | `unset DOCKER_HOST`, et mettre cette ligne de `~/.bashrc` en commentaire                                                               |
| `ch: command not found`                                                | La fonction `ch` n'existe que dans le terminal où elle a été définie | L'ajouter à `~/.bashrc` (voir [Raccourci pour le terminal](#raccourci-pour-le-terminal))                                                 |
| `NOT_AN_AGGREGATE … is not under aggregate function` dans Superset    | Superset trie sur la date brute alors que la requête regroupe par mois    | Utiliser une colonne calculée `mois = toStartOfMonth(date)` non temporelle (déjà fait pour les heatmaps)                              |
| `Failed to start remote query on a worker` (erreur 1035) dans Superset | L'exécution asynchrone est activée, sans worker Celery                   | Décocher *Asynchronous query execution* ([2.6](#26-superset))                                                                            |
| `getaddrinfo ENOTFOUND http` dans une interface                        | `http://` saisi dans le champ *Host*                                   | Mettre seulement `clickhouse` dans Host et `8123` dans Port                                                                            |
| `Table cannot have empty namespace`                                    | Une table de la base `lake` est appelée sans son namespace              | Écrire ``lake.`sante.analyses_labo` ``                                                                                                     |
| `medecin_kara` voit toutes les régions sur une table                  | La table n'est couverte par aucune règle                                  | Ajouter les règles sur cette table, sans oublier `admin_tout` ([2.4](#24-étendre-les-droits-par-ligne-aux-tables-de-la-démonstration)) |
| `default` ne voit plus rien sur une table                              | Une règle existe sur la table, mais aucune pour `default`               | `CREATE ROW POLICY admin_tout ON <table> USING 1 TO default`                                                                             |
| Export Parquet refusé (`already exists`)                              | Le fichier existe déjà dans MinIO                                        | Ajouter `SETTINGS s3_truncate_on_insert = 1` à l'export                                                                                 |
| `DELETE FROM` refusé sur `consultations_50m`                        | La table a une projection (démonstrations de l'annexe)                    | Utiliser `ALTER TABLE … DELETE`                                                                                                         |

---

## 10. Annexe : démonstrations complémentaires

Ces démonstrations ne font pas partie du déroulé de 30 minutes. Elles servent à répondre à une question du public, ou à rallonger la présentation.

### Codecs de compression

```sql
CREATE TABLE sante.codec_defaut   (id UInt64, d Date) ENGINE = MergeTree ORDER BY id;
CREATE TABLE sante.codec_optimise (id UInt64 CODEC(Delta, ZSTD), d Date CODEC(DoubleDelta, ZSTD))
ENGINE = MergeTree ORDER BY id;

INSERT INTO sante.codec_defaut   SELECT consultation_id, date_consultation FROM sante.consultations_50m;
INSERT INTO sante.codec_optimise SELECT consultation_id, date_consultation FROM sante.consultations_50m;

SELECT table, formatReadableSize(sum(data_compressed_bytes)) AS disque
FROM system.columns WHERE database = 'sante' AND table LIKE 'codec_%' GROUP BY table;
```

### Vue matérialisée : brut contre agrégats

```sql
SHOW CREATE TABLE sante.mv_cas_par_jour;

SELECT diagnostic, count() AS cas FROM sante.consultations_50m GROUP BY diagnostic ORDER BY cas DESC;  -- 50 M lignes
SELECT diagnostic, sum(nb) AS cas FROM sante.cas_par_jour      GROUP BY diagnostic ORDER BY cas DESC;  -- ~2 M lignes
```

Dans Superset, le même contraste se montre visuellement avec les tableaux de bord **Paludisme – brut** et **Paludisme – optimisé** : utilise **⋯ → Force refresh** sur chacun.

### Un cœur contre tous les cœurs

```sql
SELECT diagnostic, count(), avg(age_annees) FROM sante.consultations_50m GROUP BY diagnostic SETTINGS max_threads = 1;
SELECT diagnostic, count(), avg(age_annees) FROM sante.consultations_50m GROUP BY diagnostic;
```

### Index secondaire (recherche d'un patient)

```sql
ALTER TABLE sante.consultations_50m ADD INDEX idx_patient patient_id TYPE bloom_filter GRANULARITY 1;
ALTER TABLE sante.consultations_50m MATERIALIZE INDEX idx_patient SETTINGS mutations_sync = 2;
SELECT count() FROM sante.consultations_50m WHERE patient_id = 12345;
-- Retrait : ALTER TABLE sante.consultations_50m DROP INDEX idx_patient;
```

### Fonctions approchées et cache

```sql
SELECT uniqExact(patient_id) FROM sante.consultations_50m;
SELECT uniq(patient_id)      FROM sante.consultations_50m;     -- environ 1 % d'erreur, plus rapide

SELECT diagnostic, count() FROM sante.consultations_50m GROUP BY diagnostic SETTINGS use_query_cache = 1;  -- 2e exécution instantanée
```

### Supprimer un mois entier instantanément

```sql
CREATE TABLE sante.bench_insert AS sante.consultations_50m;
INSERT INTO sante.bench_insert SELECT * FROM sante.consultations_50m LIMIT 10000000;
SELECT partition, sum(rows) FROM system.parts
WHERE database = 'sante' AND table = 'bench_insert' AND active GROUP BY partition ORDER BY partition LIMIT 3;
ALTER TABLE sante.bench_insert DROP PARTITION '<le plus ancien mois, ex. 202411>';
-- Nettoyage : DROP TABLE sante.bench_insert;
```
