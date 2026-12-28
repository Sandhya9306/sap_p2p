-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_aging_bucket
-- MAGIC **Age ranges for open items: 0-30, 31-60, 61-90 and 90+ days**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per aging bucket |
-- MAGIC | Match key | bucket_code + src_client |
-- MAGIC | Surrogate key | aging_bucket_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 4 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | ref_aging_buckets |
-- MAGIC | Columns still NULL (rule to confirm) | none |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') (
  aging_bucket_key BIGINT,
  aging_bucket_primary_key STRING,
  bucket_code STRING,
  bucket_name STRING,
  days_from INT,
  days_to INT,
  sort_order INT,
  row_hash STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_aging_bucket') (
  aging_bucket_key BIGINT,
  aging_bucket_primary_key STRING,
  bucket_code STRING,
  bucket_name STRING,
  days_from INT,
  days_to INT,
  sort_order INT,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') (aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS aging_bucket_key, '-1' AS aging_bucket_primary_key, '-1' AS bucket_code, 'Unknown' AS bucket_name, CAST(NULL AS INT) AS days_from, CAST(NULL AS INT) AS days_to, CAST(NULL AS INT) AS sort_order, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS aging_bucket_key, '-2' AS aging_bucket_primary_key, '-2' AS bucket_code, 'Not applicable' AS bucket_name, CAST(NULL AS INT) AS days_from, CAST(NULL AS INT) AS days_to, CAST(NULL AS INT) AS sort_order, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') t WHERE t.aging_bucket_key = u.aging_bucket_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_aging_bucket')
SELECT aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- Static reference rows (ref_aging_buckets). Edit bucket edges here.
SELECT CONCAT('B', sort_order) AS aging_bucket_primary_key, t.* FROM VALUES
 ('B1','0-30 days',0,30,1),('B2','31-60 days',31,60,2),('B3','61-90 days',61,90,3),('B4','90+ days',91,999999,4)
 AS t(bucket_code,bucket_name,days_from,days_to,sort_order)
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.bucket_code ORDER BY stg.bucket_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.aging_bucket_key, (SELECT COALESCE(MAX(aging_bucket_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket')) + ROW_NUMBER() OVER (PARTITION BY (e.aging_bucket_key IS NULL) ORDER BY s.bucket_code)) AS BIGINT) AS aging_bucket_key,
    CAST(NULL AS STRING) AS aging_bucket_primary_key,
    CAST(s.bucket_code AS STRING) AS bucket_code,
    CAST(s.bucket_name AS STRING) AS bucket_name,
    CAST(s.days_from AS INT) AS days_from,
    CAST(s.days_to AS INT) AS days_to,
    CAST(s.sort_order AS INT) AS sort_order
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') e ON e.bucket_code <=> s.bucket_code AND e.aging_bucket_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(bucket_name AS STRING), '~'), COALESCE(CAST(days_from AS STRING), '~'), COALESCE(CAST(days_to AS STRING), '~'), COALESCE(CAST(sort_order AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_aging_bucket')) > 0, 'Source for dim_aging_bucket is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_aging_bucket') AS src
ON tgt.bucket_code <=> src.bucket_code AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.aging_bucket_key = src.aging_bucket_key,
    tgt.aging_bucket_primary_key = src.aging_bucket_primary_key,
    tgt.bucket_code = src.bucket_code,
    tgt.bucket_name = src.bucket_name,
    tgt.days_from = src.days_from,
    tgt.days_to = src.days_to,
    tgt.sort_order = src.sort_order,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.aging_bucket_key, src.aging_bucket_primary_key, src.bucket_code, src.bucket_name, src.days_from, src.days_to, src.sort_order, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.aging_bucket_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_aging_bucket' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN aging_bucket_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket')
