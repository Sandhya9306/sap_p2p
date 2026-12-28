-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_plant
-- MAGIC **Where goods are received or kept**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per plant (plant_code) |
-- MAGIC | Match key | plant_code + src_client |
-- MAGIC | Surrogate key | plant_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 11 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | division_map, plant_master, valuation_area, company_code_master, purchase_order_header |
-- MAGIC | Columns still NULL (rule to confirm) | region, division |
-- MAGIC
-- MAGIC **What running this notebook does:** (1) creates the gold schema and this table if they do not exist, (2) adds the unknown members -1 and -2, (3) builds the rows from Silver (with the row hash) into a staging table in `<gold>_stage`, (4) MERGEs: matched with a different hash = UPDATE, not matched = INSERT, missing in source = soft delete, (5) shows checks.
-- MAGIC
-- MAGIC Parameters: `catalog`, `silver_schema`, `gold_schema`, `load_mode` (full | incremental), `overlap_days`, `client`, `run_id`, `date_from`, `date_to`.

-- COMMAND ----------

CREATE WIDGET TEXT catalog DEFAULT 'sap_p2p';
CREATE WIDGET TEXT silver_schema DEFAULT 'silver';
CREATE WIDGET TEXT gold_schema DEFAULT 'gold';
CREATE WIDGET TEXT load_mode DEFAULT 'full';
CREATE WIDGET TEXT overlap_days DEFAULT '3';
CREATE WIDGET TEXT client DEFAULT '200';
CREATE WIDGET TEXT run_id DEFAULT 'manual';
CREATE WIDGET TEXT date_from DEFAULT '2015-01-01';
CREATE WIDGET TEXT date_to DEFAULT '2035-12-31';

-- COMMAND ----------

-- Same setting as Silver: invalid values become NULL and divide-by-zero gives NULL instead of stopping the load
SET spark.sql.ansi.enabled = false

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') (
  plant_key BIGINT,
  plant_primary_key STRING,
  plant_code STRING,
  plant_name STRING,
  plant_name_short STRING,
  country_code STRING,
  region STRING,
  division STRING,
  company_code STRING,
  company_name STRING,
  company_country_code STRING,
  supplying_plant_code STRING,
  supplying_plant_name STRING,
  row_hash STRING,
  local_currency_code STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_plant') (
  plant_key BIGINT,
  plant_primary_key STRING,
  plant_code STRING,
  plant_name STRING,
  plant_name_short STRING,
  country_code STRING,
  region STRING,
  division STRING,
  company_code STRING,
  company_name STRING,
  company_country_code STRING,
  supplying_plant_code STRING,
  supplying_plant_name STRING,
  row_hash STRING,
  local_currency_code STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') (plant_key, plant_primary_key, plant_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, supplying_plant_code, supplying_plant_name, row_hash, local_currency_code, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS plant_key, '-1' AS plant_primary_key, '-1' AS plant_code, 'Unknown' AS plant_name, 'Unknown' AS plant_name_short, 'Unknown' AS country_code, 'Unknown' AS region, 'Unknown' AS division, 'Unknown' AS company_code, 'Unknown' AS company_name, 'Unknown' AS company_country_code, 'Unknown' AS supplying_plant_code, 'Unknown' AS supplying_plant_name, 'Unknown' AS row_hash, 'Unknown' AS local_currency_code, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS plant_key, '-2' AS plant_primary_key, '-2' AS plant_code, 'Not applicable' AS plant_name, 'Not applicable' AS plant_name_short, 'Not applicable' AS country_code, 'Not applicable' AS region, 'Not applicable' AS division, 'Not applicable' AS company_code, 'Not applicable' AS company_name, 'Not applicable' AS company_country_code, 'Not applicable' AS supplying_plant_code, 'Not applicable' AS supplying_plant_name, 'Not applicable' AS row_hash, 'Not applicable' AS local_currency_code, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') t WHERE t.plant_key = u.plant_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_plant')
SELECT plant_key, plant_primary_key, plant_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, supplying_plant_code, supplying_plant_name, row_hash, local_currency_code, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_plant: One row per plant (plant_code)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): region, division
WITH base AS (
  SELECT
    b.plant_code AS plant_code,
    b.plant_name AS plant_name,
    b.plant_name_short AS plant_name_short,
    b.country_code AS country_code,
    s1.company_code AS company_code,
    s2.company_name AS company_name,
    s2.company_country_code AS company_country_code,
    s3.supplying_plant_code AS supplying_plant_code,
    b.plant_name AS supplying_plant_name,
    s2.company_currency_code AS local_currency_code
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.plant_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.valuation_area') t) x WHERE x._rn = 1) s1 ON b.client = s1.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master') t) x WHERE x._rn = 1) s2 ON b.client = s2.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_header') t) x WHERE x._rn = 1) s3 ON b.client = s3.client
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', plant_code) AS plant_primary_key,
  NULL AS region,
  NULL AS division
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.plant_code ORDER BY stg.plant_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.plant_key, (SELECT COALESCE(MAX(plant_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant')) + ROW_NUMBER() OVER (PARTITION BY (e.plant_key IS NULL) ORDER BY s.plant_code)) AS BIGINT) AS plant_key,
    CAST(s.plant_primary_key AS STRING) AS plant_primary_key,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.plant_name AS STRING) AS plant_name,
    CAST(s.plant_name_short AS STRING) AS plant_name_short,
    CAST(s.country_code AS STRING) AS country_code,
    CAST(s.region AS STRING) AS region,
    CAST(s.division AS STRING) AS division,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.company_name AS STRING) AS company_name,
    CAST(s.company_country_code AS STRING) AS company_country_code,
    CAST(s.supplying_plant_code AS STRING) AS supplying_plant_code,
    CAST(s.supplying_plant_name AS STRING) AS supplying_plant_name,
    CAST(s.local_currency_code AS STRING) AS local_currency_code
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') e ON e.plant_code <=> s.plant_code AND e.plant_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(plant_name AS STRING), '~'), COALESCE(CAST(plant_name_short AS STRING), '~'), COALESCE(CAST(country_code AS STRING), '~'), COALESCE(CAST(region AS STRING), '~'), COALESCE(CAST(division AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(company_name AS STRING), '~'), COALESCE(CAST(company_country_code AS STRING), '~'), COALESCE(CAST(supplying_plant_code AS STRING), '~'), COALESCE(CAST(supplying_plant_name AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~')), 256) AS row_hash,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp,
  current_timestamp() AS dw_update_timestamp,
  CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted
FROM final
) x

-- COMMAND ----------

-- Safety stop: never merge an empty source (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_plant')) > 0, 'Source for dim_plant is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_plant') AS src
ON tgt.plant_code <=> src.plant_code AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.plant_key = src.plant_key,
    tgt.plant_primary_key = src.plant_primary_key,
    tgt.plant_code = src.plant_code,
    tgt.plant_name = src.plant_name,
    tgt.plant_name_short = src.plant_name_short,
    tgt.country_code = src.country_code,
    tgt.region = src.region,
    tgt.division = src.division,
    tgt.company_code = src.company_code,
    tgt.company_name = src.company_name,
    tgt.company_country_code = src.company_country_code,
    tgt.supplying_plant_code = src.supplying_plant_code,
    tgt.supplying_plant_name = src.supplying_plant_name,
    tgt.row_hash = src.row_hash,
    tgt.local_currency_code = src.local_currency_code,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (plant_key, plant_primary_key, plant_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, supplying_plant_code, supplying_plant_name, row_hash, local_currency_code, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.plant_key, src.plant_primary_key, src.plant_code, src.plant_name, src.plant_name_short, src.country_code, src.region, src.division, src.company_code, src.company_name, src.company_country_code, src.supplying_plant_code, src.supplying_plant_name, src.row_hash, src.local_currency_code, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.plant_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_plant' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN plant_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant')
