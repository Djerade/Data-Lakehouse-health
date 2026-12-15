-- ============================================================
-- Données de santé FICTIVES pour ClickHouse (base « sante »)
-- Relancer le script recrée les tables et régénère tout.
-- ============================================================
CREATE DATABASE IF NOT EXISTS sante;

DROP TABLE IF EXISTS sante.etablissements;
DROP TABLE IF EXISTS sante.patients;
DROP TABLE IF EXISTS sante.consultations;
DROP TABLE IF EXISTS sante.vaccinations;
DROP TABLE IF EXISTS sante.stocks;

-- ---------- Établissements (200) ----------
CREATE TABLE sante.etablissements (
    etablissement_id UInt32,
    nom              String,
    type             LowCardinality(String),
    region           LowCardinality(String),
    district         LowCardinality(String)
) ENGINE = MergeTree ORDER BY etablissement_id;

INSERT INTO sante.etablissements
WITH
    ['Grand Lomé', 'Maritime', 'Plateaux', 'Centrale', 'Kara', 'Savanes'] AS regions,
    [
        ['Golfe', 'Agoè-Nyivé'],
        ['Lacs', 'Vo', 'Yoto', 'Zio', 'Avé'],
        ['Ogou', 'Kloto', 'Haho', 'Amou'],
        ['Tchaoudjo', 'Sotouboua', 'Tchamba', 'Blitta'],
        ['Kozah', 'Bassar', 'Dankpen', 'Binah'],
        ['Tône', 'Kpendjal', 'Oti', 'Cinkassé']
    ] AS districts,
    number % 6 + 1 AS r,
    multiIf(number < 3, 'CHU', number < 9, 'CHR', number < 39, 'CHP', number < 99, 'CMS', 'USP') AS t,
    districts[r][intHash32(number) % length(districts[r]) + 1] AS d
SELECT
    toUInt32(number + 1),
    concat(t, ' ', d, ' ', toString(number + 1)),
    t,
    regions[r],
    d
FROM numbers(200);

-- ---------- Patients (50 000) ----------
CREATE TABLE sante.patients (
    patient_id       UInt32,
    sexe             LowCardinality(String),
    date_naissance   Date,
    etablissement_id UInt32
) ENGINE = MergeTree ORDER BY patient_id;

INSERT INTO sante.patients
SELECT
    toUInt32(number + 1),
    if(rand(1) % 100 < 52, 'F', 'M'),
    -- population jeune : plus de naissances récentes
    today() - toIntervalDay(toUInt32(pow(randUniform(0, 1), 2) * 29200)),
    toUInt32(rand(2) % 200 + 1)
FROM numbers(50000);

-- ---------- Consultations (~500 000, sur 2 ans) ----------
CREATE TABLE sante.consultations (
    consultation_id   UInt64,
    patient_id        UInt32,
    etablissement_id  UInt32,
    date_consultation Date,
    sexe              LowCardinality(String),
    age_annees        UInt8,
    diagnostic        LowCardinality(String),
    tdr_paludisme     LowCardinality(String),
    issue             LowCardinality(String)
) ENGINE = MergeTree
PARTITION BY toYYYYMM(date_consultation)
ORDER BY (etablissement_id, date_consultation);

INSERT INTO sante.consultations
SELECT
    n.consultation_id,
    n.patient_id,
    p.etablissement_id,
    n.date_consultation,
    p.sexe,
    toUInt8(dateDiff('year', p.date_naissance, n.date_consultation)),
    -- paludisme plus fréquent en saison des pluies (juin à octobre)
    multiIf(
        n.d < n.s,      'Paludisme',
        n.d < n.s + 12, 'Infection respiratoire aiguë',
        n.d < n.s + 20, 'Diarrhée',
        n.d < n.s + 26, 'Hypertension artérielle',
        n.d < n.s + 30, 'Diabète',
        n.d < n.s + 35, 'Infection urinaire',
        n.d < n.s + 40, 'Malnutrition',
        n.d < n.s + 43, 'Fièvre typhoïde',
        n.d < n.s + 45, 'Tuberculose',
        n.d < n.s + 47, 'VIH',
        'Autre'
    ) AS diagnostic,
    multiIf(diagnostic = 'Paludisme', 'positif', rand(4) % 10 < 3, 'négatif', 'non fait'),
    multiIf(rand(5) % 1000 < 5, 'décédé', rand(6) % 100 < 8, 'référé', 'guéri')
FROM (
    SELECT
        number + 1 AS consultation_id,
        toUInt32(rand(1) % 50000 + 1) AS patient_id,
        today() - toIntervalDay(rand(2) % 730) AS date_consultation,
        rand(3) % 100 AS d,
        if(toMonth(date_consultation) BETWEEN 6 AND 10, 45, 25) AS s
    FROM numbers(500000)
) AS n
INNER JOIN sante.patients AS p ON p.patient_id = n.patient_id
WHERE n.date_consultation >= p.date_naissance;

-- ---------- Vaccinations (enfants de moins de 5 ans) ----------
CREATE TABLE sante.vaccinations (
    vaccination_id   UInt64,
    patient_id       UInt32,
    etablissement_id UInt32,
    date_vaccination Date,
    vaccin           LowCardinality(String),
    dose             UInt8
) ENGINE = MergeTree ORDER BY (etablissement_id, date_vaccination);

INSERT INTO sante.vaccinations
SELECT rowNumberInAllBlocks() + 1, patient_id, etablissement_id, date_vaccination, vaccin, dose
FROM (
    SELECT
        patient_id,
        etablissement_id,
        -- (vaccin, dose, âge en jours au calendrier)
        arrayJoin([
            ('BCG', 1, 0), ('VPO', 1, 42), ('Penta', 1, 42), ('Penta', 2, 70), ('Penta', 3, 98),
            ('PCV', 1, 42), ('Rotavirus', 1, 42), ('RTS,S paludisme', 1, 150),
            ('RR', 1, 270), ('Fièvre jaune', 1, 270)
        ]) AS v,
        tupleElement(v, 1) AS vaccin,
        toUInt8(tupleElement(v, 2)) AS dose,
        date_naissance + toIntervalDay(tupleElement(v, 3)) AS date_prevue
    FROM sante.patients
    WHERE date_naissance >= today() - toIntervalYear(5)
)
ARRAY JOIN [date_prevue + toIntervalDay(rand(1) % 21)] AS date_vaccination
WHERE date_vaccination <= today()
  AND rand(2) % 100 < 85;   -- couverture d'environ 85 %

-- ---------- Stocks mensuels de médicaments (24 mois) ----------
CREATE TABLE sante.stocks (
    mois               Date,
    etablissement_id   UInt32,
    produit            LowCardinality(String),
    stock_initial      UInt32,
    quantite_recue     UInt32,
    quantite_consommee UInt32,
    stock_final        UInt32
) ENGINE = MergeTree ORDER BY (etablissement_id, produit, mois);

INSERT INTO sante.stocks
SELECT
    mois,
    etablissement_id,
    produit,
    toUInt32(rand(1) % 500) AS stock_initial,
    toUInt32(rand(2) % 400) AS quantite_recue,
    toUInt32(rand(3) % 600) AS quantite_consommee,
    toUInt32(greatest(toInt64(stock_initial) + quantite_recue - quantite_consommee, 0))
FROM (
    SELECT
        toStartOfMonth(today()) - toIntervalMonth(m.number) AS mois,
        toUInt32(e.number + 1) AS etablissement_id,
        arrayJoin([
            'ACT (artéméther-luméfantrine)', 'TDR paludisme', 'Paracétamol 500 mg',
            'Amoxicilline 250 mg', 'SRO', 'Zinc 20 mg', 'Metformine 500 mg', 'Vaccin Penta'
        ]) AS produit
    FROM numbers(200) AS e
    CROSS JOIN numbers(24) AS m
);
