# Démonstration Apache Iceberg

**Message central :** Iceberg transforme un dossier de fichiers Parquet en **vraie table** : transactions, versions, schéma qui évolue, format ouvert à plusieurs moteurs.

Les requêtes SQL se lancent dans Trino (`docker exec -it trino trino`). Les écritures se font dans `iceberg.demo_iceberg` ; `iceberg.sante` n'est jamais modifié.

Préparation, plan B et dépannage : [DEMONSTRATION_ICEBERG_COMPLET.md](DEMONSTRATION_ICEBERG_COMPLET.md).

---

## 1. Anatomie d'une table

```sql
SHOW CREATE TABLE iceberg.sante.analyses_labo;            -- PARQUET, s3://warehouse/…, partitionnée par mois

SELECT regexp_extract(file_path, '[^/]+$') AS fichier,
       record_count AS lignes, file_size_in_bytes AS octets
FROM iceberg.sante."analyses_labo$files";                  -- 12 fichiers Parquet
```

**À montrer :** http://localhost:9011/buckets/warehouse/sante/ → dossier de la table → `data/` (Parquet) et `metadata/` (JSON, Avro).

- **Ce qu'on montre :** une table Iceberg n'est rien d'autre que des fichiers Parquet ordinaires dans SeaweedFS, accompagnés de fichiers de métadonnées. La table `$files` liste exactement les fichiers qu'on voit dans le navigateur.
- **Utilité :** les données restent dans un format ouvert et bon marché, lisible sans logiciel propriétaire. Les métadonnées disent quels fichiers font partie de la table, avec leurs statistiques : c'est ce qui permet tout le reste (transactions, versions, lectures rapides).

---

## 2. Le catalogue

```bash
P=$(curl -s "localhost:8181/catalog/v1/config?warehouse=warehouse" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["defaults"]["prefix"])')
curl -s localhost:8181/catalog/v1/$P/namespaces/sante/tables/analyses_labo | grep -o '"metadata-location":"[^"]*"'
```

**À montrer :** http://localhost:8181/ui → warehouse → sante → analyses_labo.

- **Ce qu'on montre :** le catalogue Lakekeeper ne stocke presque rien : pour chaque table, un pointeur vers son fichier de métadonnées actuel (`metadata.json`).
- **Utilité :** c'est lui qui dit à tous les moteurs quelle est **la** bonne version de la table. Une écriture ne devient visible que quand ce pointeur avance, d'un seul coup : c'est la base des transactions. Sans catalogue, les fichiers existent mais personne ne sait lesquels sont à jour.

---

## 3. Partitionnement caché

```sql
EXPLAIN ANALYZE
SELECT count(*) FROM iceberg.sante.analyses_labo
WHERE date_analyse BETWEEN DATE '2025-03-01' AND DATE '2025-03-31';
-- TableScan … Input: 1251 rows (0B), Splits: 1   → 1 fichier sur 12, 0 octet lu
```

- **Ce qu'on montre :** on filtre simplement sur la colonne `date_analyse`, et Trino n'ouvre qu'**un fichier sur douze** (celui de mars). Il compte même les lignes sans lire de données (`0B`), grâce aux statistiques des métadonnées.
- **Utilité :** les requêtes restent rapides même sur des années d'historique, sans que l'utilisateur ait à connaître l'organisation physique des fichiers (contrairement à Hive, où il fallait filtrer sur une colonne de partition spéciale). Moins de données lues = requêtes plus rapides et moins coûteuses.

---

## 4. Transactions ACID

```sql
CREATE SCHEMA IF NOT EXISTS iceberg.demo_iceberg;

CREATE TABLE iceberg.demo_iceberg.vaccinations
WITH (partitioning = ARRAY['month(date_vaccination)'])
AS SELECT * FROM iceberg.sante.vaccinations;               -- 15 000 lignes

UPDATE iceberg.demo_iceberg.vaccinations SET statut = 'annulé' WHERE vaccination_id <= 10;

DELETE FROM iceberg.demo_iceberg.vaccinations WHERE vaccin = 'BCG' AND numero_dose = 3;

MERGE INTO iceberg.demo_iceberg.vaccinations AS t
USING (VALUES (11, 'rattrapé'), (999999, 'nouveau')) AS s(vaccination_id, statut)
ON t.vaccination_id = s.vaccination_id
WHEN MATCHED THEN UPDATE SET statut = s.statut
WHEN NOT MATCHED THEN INSERT (vaccination_id, statut) VALUES (s.vaccination_id, s.statut);

-- Le DELETE n'a réécrit aucun fichier : il a ajouté des fichiers de suppression (content = 1)
SELECT content, count(*) AS fichiers FROM iceberg.demo_iceberg."vaccinations$files" GROUP BY content;
```

**À montrer :** relancer la commande `curl` de la partie 2 sur `demo_iceberg/tables/vaccinations` : le numéro du `metadata.json` augmente à chaque écriture.

- **Ce qu'on montre :** on modifie (`UPDATE`), supprime (`DELETE`) et synchronise (`MERGE`) des lignes dans des fichiers Parquet, ce qui est impossible avec un simple dossier de fichiers. Chaque opération est une transaction : soit elle réussit entièrement, soit rien ne change. Le `DELETE` ajoute une liste de lignes à ignorer au lieu de tout réécrire.
- **Utilité :** corriger une erreur de saisie, appliquer une suppression demandée (droit à l'oubli), ou synchroniser une source comme DHIS2 avec `MERGE` **sans créer de doublons**. Les lecteurs ne voient jamais une écriture à moitié terminée.

---

## 5. Écritures simultanées

```bash
for i in 1 2 3 4; do
  docker exec trino trino --execute \
    "INSERT INTO iceberg.demo_iceberg.vaccinations (vaccination_id, statut) VALUES (${i}000000, 'parallele')" &
done; wait
```

```sql
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations WHERE statut = 'parallele';   -- 4
```

- **Ce qu'on montre :** 4 écritures lancées en même temps sur la même table aboutissent toutes, sans verrou et sans perte. Chaque écrivain prépare sa version ; s'il est devancé, il vérifie l'absence de conflit et réessaie (concurrence optimiste).
- **Utilité :** plusieurs traitements peuvent alimenter la même table en parallèle (Airflow qui charge, dbt qui transforme) sans se bloquer ni s'écraser.

---

## 6. Voyager dans le temps

```sql
-- Toutes les versions
SELECT snapshot_id, committed_at, operation, summary['total-records'] AS total
FROM iceberg.demo_iceberg."vaccinations$snapshots"
ORDER BY committed_at;

-- Relire la 1re version
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations FOR VERSION AS OF <id_du_1er_snapshot>;   -- 15 000

-- Revenir à la 1re version
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE rollback_to_snapshot(<id_du_1er_snapshot>);
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations;                                         -- 15 000
```

- **Ce qu'on montre :** chaque écriture des parties 4 et 5 a créé une version datée (snapshot). On peut relire la table telle qu'elle était à n'importe quelle version, puis annuler toutes les modifications en une commande.
- **Utilité :** après un chargement erroné, on revient à l'état d'hier **sans restaurer de sauvegarde**. On peut aussi reproduire un rapport à l'identique ou retracer ce qui a changé et quand : une piste d'audit, précieuse pour des données de santé.

---

## 7. Un autre moteur (Python) et les tags

```bash
docker run --rm --network datalake_default python:3.12-slim sh -c 'pip install -q --root-user-action=ignore "pyiceberg[pyarrow]" && python -c "
from pyiceberg.catalog import load_catalog
cat = load_catalog(\"lk\", type=\"rest\", uri=\"http://lakekeeper:8181/catalog\", warehouse=\"warehouse\",
                   **{\"s3.access-key-id\": \"lakeadmin\", \"s3.secret-access-key\": \"lakeadmin-secret\"})
t = cat.load_table(\"demo_iceberg.vaccinations\")
print(\"Lignes BCG lues par Python :\", t.scan(row_filter=\"vaccin == \x27BCG\x27\").to_arrow().num_rows)
t.manage_snapshots().create_tag(t.current_snapshot().snapshot_id, \"cloture_2025\").commit()
"'
```

```sql
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations WHERE vaccin = 'BCG';            -- même nombre que Python
SELECT * FROM iceberg.demo_iceberg."vaccinations$refs";                                 -- main + cloture_2025
SELECT count(*) FROM iceberg.demo_iceberg.vaccinations FOR VERSION AS OF 'cloture_2025';
```

- **Ce qu'on montre :** un programme Python (PyIceberg), totalement indépendant de Trino, lit la même table et obtient le même résultat. Il pose ensuite un **tag** `cloture_2025`, un nom permanent sur la version actuelle, que Trino voit immédiatement.
- **Utilité :** le format est ouvert : aucun moteur ne « possède » les données, chaque outil (Trino, Python, Spark…) y accède directement. Le tag protège une version de référence (clôture annuelle, rapport officiel) : elle ne sera jamais supprimée par l'entretien.

---

## 8. Faire évoluer le schéma

```sql
ALTER TABLE iceberg.demo_iceberg.vaccinations ADD COLUMN lot_vaccin varchar;           -- aucun fichier réécrit
ALTER TABLE iceberg.demo_iceberg.vaccinations RENAME COLUMN statut TO statut_dose;     -- anciens fichiers toujours lisibles
SELECT statut_dose, count(*) FROM iceberg.demo_iceberg.vaccinations GROUP BY 1;

-- Supprimer puis recréer une colonne : les anciennes valeurs ne reviennent pas
UPDATE iceberg.demo_iceberg.vaccinations SET lot_vaccin = 'LOT-A' WHERE vaccination_id <= 5;
ALTER TABLE iceberg.demo_iceberg.vaccinations DROP COLUMN lot_vaccin;
ALTER TABLE iceberg.demo_iceberg.vaccinations ADD COLUMN lot_vaccin varchar;
SELECT vaccination_id, lot_vaccin FROM iceberg.demo_iceberg.vaccinations WHERE vaccination_id <= 5;   -- NULL
```

- **Ce qu'on montre :** on ajoute, renomme et supprime des colonnes instantanément, sans réécrire un seul fichier. Les anciens fichiers contiennent toujours une colonne `statut`, et pourtant la lecture sous le nom `statut_dose` fonctionne. Une colonne recréée avec le même nom reste vide : Iceberg suit les colonnes par un **identifiant**, pas par leur nom.
- **Utilité :** quand une source comme DHIS2 ajoute ou renomme un champ, le data lake suit sans migration lourde ni risque de corruption, et sans « données fantômes » qui réapparaîtraient par erreur.

---

## 9. Faire évoluer le partitionnement

```sql
ALTER TABLE iceberg.demo_iceberg.vaccinations
SET PROPERTIES partitioning = ARRAY['month(date_vaccination)', 'vaccin'];

INSERT INTO iceberg.demo_iceberg.vaccinations (vaccination_id, vaccin, date_vaccination, statut_dose)
VALUES (2000001, 'BCG', DATE '2026-11-19', 'nouveau');

SELECT partition, record_count AS lignes, file_count AS fichiers
FROM iceberg.demo_iceberg."vaccinations$partitions"
ORDER BY partition.date_vaccination_month DESC
LIMIT 5;                                                    -- vaccin = NULL (ancien) / BCG (nouveau)
```

- **Ce qu'on montre :** on change la façon de découper la table (par mois **et** par vaccin). Les anciens fichiers gardent leur découpage, les nouveaux suivent le nouveau, et les deux coexistent dans la même table.
- **Utilité :** quand les volumes ou les usages changent, on adapte l'organisation des données **sans tout réécrire**. Avec Hive, cela imposait de recharger toute la table.

---

## 10. Lu par ClickHouse

Dans CH-UI (http://localhost:3488) :

```sql
SELECT vaccin, count() AS doses
FROM lake.`demo_iceberg.vaccinations`
GROUP BY vaccin
ORDER BY doses DESC;
```

- **Ce qu'on montre :** ClickHouse lit la table écrite par Trino et marquée par Python, au même état (ligne insérée et colonne renommée comprises), en passant par le même catalogue.
- **Utilité :** une seule copie des données sert plusieurs outils : Trino pour transformer, ClickHouse pour les tableaux de bord, Python pour l'analyse. Pas de duplication, pas d'écarts entre systèmes.

---

## 11. Entretien

```sql
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE optimize;                                         -- compaction
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE expire_snapshots(retention_threshold => '7d');    -- vieilles versions
ALTER TABLE iceberg.demo_iceberg.vaccinations EXECUTE remove_orphan_files(retention_threshold => '7d'); -- fichiers inutiles

SELECT content, count(*) AS fichiers FROM iceberg.demo_iceberg."vaccinations$files" GROUP BY content;   -- moins de fichiers, plus de content = 1
```

- **Ce qu'on montre :** `optimize` fusionne les petits fichiers et applique les suppressions en attente ; `expire_snapshots` et `remove_orphan_files` suppriment les versions anciennes et les fichiers devenus inutiles. (Ici, la table a moins de 7 jours : ces deux commandes ne suppriment encore rien.)
- **Utilité :** comme Iceberg ne modifie jamais un fichier existant, les fichiers s'accumulent. Sans entretien, les requêtes ralentissent et le stockage grossit sans fin. Ces commandes se planifient chaque nuit dans Airflow ; les versions marquées d'un tag restent protégées.

---

## À retenir

1. Une **vraie table** sur des fichiers Parquet ouverts.
2. Des **transactions** (`UPDATE`, `DELETE`, `MERGE`) et des écritures simultanées sans verrou.
3. Un **catalogue** (Lakekeeper) qui valide chaque écriture de façon atomique.
4. Des **versions** : relire le passé, poser un tag, revenir en arrière.
5. Un schéma et un partitionnement qui **évoluent sans réécriture**.
6. Un **format ouvert** : Trino, Python et ClickHouse partagent les mêmes tables.

---

## Remise à zéro

```sql
DROP TABLE IF EXISTS iceberg.demo_iceberg.vaccinations;
DROP SCHEMA IF EXISTS iceberg.demo_iceberg;
```
