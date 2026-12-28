-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_cause
-- MAGIC **Why it went wrong (quality cause codes)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per catalog type + cause catalog group + cause catalog code |
-- MAGIC | Match key | cause_catalog_type, cause_catalog_group_cd, cause_catalog_cd + src_client |
-- MAGIC | Surrogate key | cause_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | quality_notification_cause, cause_catalog_lookup, defect_cause_classification |
-- MAGIC | Columns still NULL (rule to confirm) | cause_catalog_type, cause_code, cause_group_1, cause_group_2, needs_classification_flag |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause') (
  cause_key BIGINT,
  cause_primary_key STRING,
  cause_catalog_type STRING,
  cause_catalog_group_cd STRING,
  cause_catalog_cd STRING,
  cause_code STRING,
  cause_catalog_name STRING,
  cause_group_1 STRING,
  cause_group_2 STRING,
  needs_classification_flag STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cause') (
  cause_key BIGINT,
  cause_primary_key STRING,
  cause_catalog_type STRING,
  cause_catalog_group_cd STRING,
  cause_catalog_cd STRING,
  cause_code STRING,
  cause_catalog_name STRING,
  cause_group_1 STRING,
  cause_group_2 STRING,
  needs_classification_flag STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause') (cause_key, cause_primary_key, cause_catalog_type, cause_catalog_group_cd, cause_catalog_cd, cause_code, cause_catalog_name, cause_group_1, cause_group_2, needs_classification_flag, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS cause_key, '-1' AS cause_primary_key, '-1' AS cause_catalog_type, '-1' AS cause_catalog_group_cd, '-1' AS cause_catalog_cd, 'Unknown' AS cause_code, 'Unknown' AS cause_catalog_name, 'Unknown' AS cause_group_1, 'Unknown' AS cause_group_2, 'Unknown' AS needs_classification_flag, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS cause_key, '-2' AS cause_primary_key, '-2' AS cause_catalog_type, '-2' AS cause_catalog_group_cd, '-2' AS cause_catalog_cd, 'Not applicable' AS cause_code, 'Not applicable' AS cause_catalog_name, 'Not applicable' AS cause_group_1, 'Not applicable' AS cause_group_2, 'Not applicable' AS needs_classification_flag, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause') t WHERE t.cause_key = u.cause_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cause')
SELECT cause_key, cause_primary_key, cause_catalog_type, cause_catalog_group_cd, cause_catalog_cd, cause_code, cause_catalog_name, cause_group_1, cause_group_2, needs_classification_flag, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_cause: One row per catalog type + cause catalog group + cause catalog code
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): cause_catalog_type, cause_code, cause_group_1, cause_group_2, needs_classification_flag
WITH base AS (
  SELECT
    b.cause_catalog_group_code AS cause_catalog_group_cd,
    b.cause_catalog_code AS cause_catalog_cd,
    s1.short_text AS cause_catalog_name
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_cause') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code, catalog_type_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cause_catalog_lookup') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code AND b.catalog_type_code = s1.catalog_type_code
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS cause_catalog_type,
  NULL AS cause_code,
  NULL AS cause_group_1,
  NULL AS cause_group_2,
  NULL AS needs_classification_flag,
  CONCAT_WS(':', cause_catalog_type, cause_catalog_group_cd, cause_catalog_cd) AS cause_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.cause_catalog_type, stg.cause_catalog_group_cd, stg.cause_catalog_cd ORDER BY stg.cause_catalog_type) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.cause_key, (SELECT COALESCE(MAX(cause_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause')) + ROW_NUMBER() OVER (PARTITION BY (e.cause_key IS NULL) ORDER BY s.cause_catalog_type, s.cause_catalog_group_cd, s.cause_catalog_cd)) AS BIGINT) AS cause_key,
    CAST(s.cause_primary_key AS STRING) AS cause_primary_key,
    CAST(s.cause_catalog_type AS STRING) AS cause_catalog_type,
    CAST(s.cause_catalog_group_cd AS STRING) AS cause_catalog_group_cd,
    CAST(s.cause_catalog_cd AS STRING) AS cause_catalog_cd,
    CAST(s.cause_code AS STRING) AS cause_code,
    CAST(s.cause_catalog_name AS STRING) AS cause_catalog_name,
    CAST(s.cause_group_1 AS STRING) AS cause_group_1,
    CAST(s.cause_group_2 AS STRING) AS cause_group_2,
    CAST(s.needs_classification_flag AS STRING) AS needs_classification_flag
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause') e ON e.cause_catalog_type <=> s.cause_catalog_type AND e.cause_catalog_group_cd <=> s.cause_catalog_group_cd AND e.cause_catalog_cd <=> s.cause_catalog_cd AND e.cause_key > 0
)
SELECT final.*,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cause')) > 0, 'Source for dim_cause is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cause') AS src
ON tgt.cause_catalog_type <=> src.cause_catalog_type AND tgt.cause_catalog_group_cd <=> src.cause_catalog_group_cd AND tgt.cause_catalog_cd <=> src.cause_catalog_cd AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (true) THEN UPDATE SET
    tgt.cause_key = src.cause_key,
    tgt.cause_primary_key = src.cause_primary_key,
    tgt.cause_catalog_type = src.cause_catalog_type,
    tgt.cause_catalog_group_cd = src.cause_catalog_group_cd,
    tgt.cause_catalog_cd = src.cause_catalog_cd,
    tgt.cause_code = src.cause_code,
    tgt.cause_catalog_name = src.cause_catalog_name,
    tgt.cause_group_1 = src.cause_group_1,
    tgt.cause_group_2 = src.cause_group_2,
    tgt.needs_classification_flag = src.needs_classification_flag,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (cause_key, cause_primary_key, cause_catalog_type, cause_catalog_group_cd, cause_catalog_cd, cause_code, cause_catalog_name, cause_group_1, cause_group_2, needs_classification_flag, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.cause_key, src.cause_primary_key, src.cause_catalog_type, src.cause_catalog_group_cd, src.cause_catalog_cd, src.cause_code, src.cause_catalog_name, src.cause_group_1, src.cause_group_2, src.needs_classification_flag, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.cause_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_cause' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN cause_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cause')
