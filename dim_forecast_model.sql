-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_forecast_model
-- MAGIC **How each forecast is calculated (forecast model and period bucket)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per forecast model code |
-- MAGIC | Match key | forecast_model_code + src_client |
-- MAGIC | Surrogate key | forecast_model_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 4 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_plant (MARC), domain_text (DD07T), forecast_parameters (PROP) |
-- MAGIC | Columns still NULL (rule to confirm) | forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') (
  forecast_model_key BIGINT,
  forecast_model_primary_key STRING,
  forecast_model_code STRING,
  forecast_model_name STRING,
  forecast_model_family STRING,
  period_indicator_code STRING,
  period_indicator_name STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_forecast_model') (
  forecast_model_key BIGINT,
  forecast_model_primary_key STRING,
  forecast_model_code STRING,
  forecast_model_name STRING,
  forecast_model_family STRING,
  period_indicator_code STRING,
  period_indicator_name STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') (forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS forecast_model_key, '-1' AS forecast_model_primary_key, '-1' AS forecast_model_code, 'Unknown' AS forecast_model_name, 'Unknown' AS forecast_model_family, 'Unknown' AS period_indicator_code, 'Unknown' AS period_indicator_name, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS forecast_model_key, '-2' AS forecast_model_primary_key, '-2' AS forecast_model_code, 'Not applicable' AS forecast_model_name, 'Not applicable' AS forecast_model_family, 'Not applicable' AS period_indicator_code, 'Not applicable' AS period_indicator_name, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') t WHERE t.forecast_model_key = u.forecast_model_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_forecast_model')
SELECT forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_forecast_model: One row per forecast model code
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name
WITH base AS (
  SELECT
    1 AS _dummy
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS forecast_model_code,
  NULL AS forecast_model_name,
  NULL AS forecast_model_family,
  NULL AS period_indicator_code,
  NULL AS period_indicator_name,
  CONCAT_WS(':', forecast_model_code) AS forecast_model_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.forecast_model_code ORDER BY stg.forecast_model_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.forecast_model_key, (SELECT COALESCE(MAX(forecast_model_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model')) + ROW_NUMBER() OVER (PARTITION BY (e.forecast_model_key IS NULL) ORDER BY s.forecast_model_code)) AS BIGINT) AS forecast_model_key,
    CAST(s.forecast_model_primary_key AS STRING) AS forecast_model_primary_key,
    CAST(s.forecast_model_code AS STRING) AS forecast_model_code,
    CAST(s.forecast_model_name AS STRING) AS forecast_model_name,
    CAST(s.forecast_model_family AS STRING) AS forecast_model_family,
    CAST(s.period_indicator_code AS STRING) AS period_indicator_code,
    CAST(s.period_indicator_name AS STRING) AS period_indicator_name
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') e ON e.forecast_model_code <=> s.forecast_model_code AND e.forecast_model_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(forecast_model_name AS STRING), '~'), COALESCE(CAST(forecast_model_family AS STRING), '~'), COALESCE(CAST(period_indicator_code AS STRING), '~'), COALESCE(CAST(period_indicator_name AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_forecast_model')) > 0, 'Source for dim_forecast_model is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_forecast_model') AS src
ON tgt.forecast_model_code <=> src.forecast_model_code AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.forecast_model_key = src.forecast_model_key,
    tgt.forecast_model_primary_key = src.forecast_model_primary_key,
    tgt.forecast_model_code = src.forecast_model_code,
    tgt.forecast_model_name = src.forecast_model_name,
    tgt.forecast_model_family = src.forecast_model_family,
    tgt.period_indicator_code = src.period_indicator_code,
    tgt.period_indicator_name = src.period_indicator_name,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.forecast_model_key, src.forecast_model_primary_key, src.forecast_model_code, src.forecast_model_name, src.forecast_model_family, src.period_indicator_code, src.period_indicator_name, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.forecast_model_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_forecast_model' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN forecast_model_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model')
