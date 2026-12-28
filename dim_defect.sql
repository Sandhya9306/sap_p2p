-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_defect
-- MAGIC **What went wrong (quality defect codes)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per catalog type + defect catalog group + defect catalog code |
-- MAGIC | Match key | defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd + src_client |
-- MAGIC | Surrogate key | defect_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | quality_notification_defect, cause_catalog_lookup, defect_catalog_lookup |
-- MAGIC | Columns still NULL (rule to confirm) | defect_catalog_type, defect_code, error_type_cd, error_type_desc |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') (
  defect_key BIGINT,
  defect_primary_key STRING,
  defect_catalog_type STRING,
  defect_catalog_group_cd STRING,
  defect_catalog_cd STRING,
  defect_code STRING,
  defect_description STRING,
  defect_location_group_cd STRING,
  defect_location_cd STRING,
  defect_location_catalog_name STRING,
  error_type_cd STRING,
  error_type_desc STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_defect') (
  defect_key BIGINT,
  defect_primary_key STRING,
  defect_catalog_type STRING,
  defect_catalog_group_cd STRING,
  defect_catalog_cd STRING,
  defect_code STRING,
  defect_description STRING,
  defect_location_group_cd STRING,
  defect_location_cd STRING,
  defect_location_catalog_name STRING,
  error_type_cd STRING,
  error_type_desc STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') (defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS defect_key, '-1' AS defect_primary_key, '-1' AS defect_catalog_type, '-1' AS defect_catalog_group_cd, '-1' AS defect_catalog_cd, 'Unknown' AS defect_code, 'Unknown' AS defect_description, 'Unknown' AS defect_location_group_cd, 'Unknown' AS defect_location_cd, 'Unknown' AS defect_location_catalog_name, 'Unknown' AS error_type_cd, 'Unknown' AS error_type_desc, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS defect_key, '-2' AS defect_primary_key, '-2' AS defect_catalog_type, '-2' AS defect_catalog_group_cd, '-2' AS defect_catalog_cd, 'Not applicable' AS defect_code, 'Not applicable' AS defect_description, 'Not applicable' AS defect_location_group_cd, 'Not applicable' AS defect_location_cd, 'Not applicable' AS defect_location_catalog_name, 'Not applicable' AS error_type_cd, 'Not applicable' AS error_type_desc, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') t WHERE t.defect_key = u.defect_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_defect')
SELECT defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_defect: One row per catalog type + defect catalog group + defect catalog code
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): defect_catalog_type, defect_code, error_type_cd, error_type_desc
WITH base AS (
  SELECT
    b.defect_catalog_group_code AS defect_catalog_group_cd,
    b.damage_code AS defect_catalog_cd,
    s1.short_text AS defect_description,
    b.defect_location_group_code AS defect_location_group_cd,
    b.defect_location_code AS defect_location_cd,
    s1.short_text AS defect_location_catalog_name
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_defect') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cause_catalog_lookup') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS defect_catalog_type,
  NULL AS defect_code,
  NULL AS error_type_cd,
  NULL AS error_type_desc,
  CONCAT_WS(':', defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd) AS defect_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.defect_catalog_type, stg.defect_catalog_group_cd, stg.defect_catalog_cd ORDER BY stg.defect_catalog_type) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.defect_key, (SELECT COALESCE(MAX(defect_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect')) + ROW_NUMBER() OVER (PARTITION BY (e.defect_key IS NULL) ORDER BY s.defect_catalog_type, s.defect_catalog_group_cd, s.defect_catalog_cd)) AS BIGINT) AS defect_key,
    CAST(s.defect_primary_key AS STRING) AS defect_primary_key,
    CAST(s.defect_catalog_type AS STRING) AS defect_catalog_type,
    CAST(s.defect_catalog_group_cd AS STRING) AS defect_catalog_group_cd,
    CAST(s.defect_catalog_cd AS STRING) AS defect_catalog_cd,
    CAST(s.defect_code AS STRING) AS defect_code,
    CAST(s.defect_description AS STRING) AS defect_description,
    CAST(s.defect_location_group_cd AS STRING) AS defect_location_group_cd,
    CAST(s.defect_location_cd AS STRING) AS defect_location_cd,
    CAST(s.defect_location_catalog_name AS STRING) AS defect_location_catalog_name,
    CAST(s.error_type_cd AS STRING) AS error_type_cd,
    CAST(s.error_type_desc AS STRING) AS error_type_desc
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') e ON e.defect_catalog_type <=> s.defect_catalog_type AND e.defect_catalog_group_cd <=> s.defect_catalog_group_cd AND e.defect_catalog_cd <=> s.defect_catalog_cd AND e.defect_key > 0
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_defect')) > 0, 'Source for dim_defect is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_defect') AS src
ON tgt.defect_catalog_type <=> src.defect_catalog_type AND tgt.defect_catalog_group_cd <=> src.defect_catalog_group_cd AND tgt.defect_catalog_cd <=> src.defect_catalog_cd AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (true) THEN UPDATE SET
    tgt.defect_key = src.defect_key,
    tgt.defect_primary_key = src.defect_primary_key,
    tgt.defect_catalog_type = src.defect_catalog_type,
    tgt.defect_catalog_group_cd = src.defect_catalog_group_cd,
    tgt.defect_catalog_cd = src.defect_catalog_cd,
    tgt.defect_code = src.defect_code,
    tgt.defect_description = src.defect_description,
    tgt.defect_location_group_cd = src.defect_location_group_cd,
    tgt.defect_location_cd = src.defect_location_cd,
    tgt.defect_location_catalog_name = src.defect_location_catalog_name,
    tgt.error_type_cd = src.error_type_cd,
    tgt.error_type_desc = src.error_type_desc,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.defect_key, src.defect_primary_key, src.defect_catalog_type, src.defect_catalog_group_cd, src.defect_catalog_cd, src.defect_code, src.defect_description, src.defect_location_group_cd, src.defect_location_cd, src.defect_location_catalog_name, src.error_type_cd, src.error_type_desc, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.defect_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_defect' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN defect_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect')
