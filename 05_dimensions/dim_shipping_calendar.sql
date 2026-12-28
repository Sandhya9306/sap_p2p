-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_shipping_calendar
-- MAGIC **Working days per plant (factory calendar)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per plant and calendar date |
-- MAGIC | Match key | plant_code, calendar_date + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 14 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | plant_master, factory_calendar |
-- MAGIC | Columns still NULL (rule to confirm) | id, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp |
-- MAGIC
-- MAGIC **What running this notebook does:** (1) creates the gold schema and this table if they do not exist, (2) (3) builds the rows from Silver (with the row hash) into a staging table in `<gold>_stage`, (4) MERGEs: matched with a different hash = UPDATE, not matched = INSERT, missing in source = soft delete, (5) shows checks.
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar') (
  row_hash STRING,
  id STRING,
  plant_code STRING,
  factory_calendar_id STRING,
  factory_calendar_description STRING,
  calendar_date DATE,
  short_day_1 STRING,
  work_day_indicator STRING,
  status STRING,
  next_work_day DATE,
  short_day_2 STRING,
  last_work_day DATE,
  working_day_num INT,
  no_of_wrkday_in_month INT,
  work_day STRING,
  created_timestamp TIMESTAMP,
  updated_timestamp TIMESTAMP,
  refresh_timestamp TIMESTAMP,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_system STRING,
  is_deleted BOOLEAN,
  src_client STRING
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_shipping_calendar') (
  row_hash STRING,
  id STRING,
  plant_code STRING,
  factory_calendar_id STRING,
  factory_calendar_description STRING,
  calendar_date DATE,
  short_day_1 STRING,
  work_day_indicator STRING,
  status STRING,
  next_work_day DATE,
  short_day_2 STRING,
  last_work_day DATE,
  working_day_num INT,
  no_of_wrkday_in_month INT,
  work_day STRING,
  created_timestamp TIMESTAMP,
  updated_timestamp TIMESTAMP,
  refresh_timestamp TIMESTAMP,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_system STRING,
  is_deleted BOOLEAN,
  src_client STRING
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_shipping_calendar')
SELECT row_hash, id, plant_code, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, is_deleted, src_client
FROM (
WITH stg AS (
-- dim_shipping_calendar: One row per plant and calendar date
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): id, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp
WITH base AS (
  SELECT
    b.plant_code AS plant_code
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.plant_master') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS id,
  NULL AS factory_calendar_id,
  NULL AS factory_calendar_description,
  NULL AS calendar_date,
  NULL AS short_day_1,
  NULL AS work_day_indicator,
  NULL AS status,
  NULL AS next_work_day,
  NULL AS short_day_2,
  NULL AS last_work_day,
  NULL AS working_day_num,
  NULL AS no_of_wrkday_in_month,
  NULL AS work_day,
  NULL AS created_timestamp,
  NULL AS updated_timestamp,
  NULL AS refresh_timestamp
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.plant_code, stg.calendar_date ORDER BY stg.plant_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.id AS STRING) AS id,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.factory_calendar_id AS STRING) AS factory_calendar_id,
    CAST(s.factory_calendar_description AS STRING) AS factory_calendar_description,
    CAST(s.calendar_date AS DATE) AS calendar_date,
    CAST(s.short_day_1 AS STRING) AS short_day_1,
    CAST(s.work_day_indicator AS STRING) AS work_day_indicator,
    CAST(s.status AS STRING) AS status,
    CAST(s.next_work_day AS DATE) AS next_work_day,
    CAST(s.short_day_2 AS STRING) AS short_day_2,
    CAST(s.last_work_day AS DATE) AS last_work_day,
    CAST(s.working_day_num AS INT) AS working_day_num,
    CAST(s.no_of_wrkday_in_month AS INT) AS no_of_wrkday_in_month,
    CAST(s.work_day AS STRING) AS work_day,
    CAST(s.created_timestamp AS TIMESTAMP) AS created_timestamp,
    CAST(s.updated_timestamp AS TIMESTAMP) AS updated_timestamp,
    CAST(s.refresh_timestamp AS TIMESTAMP) AS refresh_timestamp
  FROM dedup s
  

)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(factory_calendar_id AS STRING), '~'), COALESCE(CAST(factory_calendar_description AS STRING), '~'), COALESCE(CAST(short_day_1 AS STRING), '~'), COALESCE(CAST(work_day_indicator AS STRING), '~'), COALESCE(CAST(status AS STRING), '~'), COALESCE(CAST(next_work_day AS STRING), '~'), COALESCE(CAST(short_day_2 AS STRING), '~'), COALESCE(CAST(last_work_day AS STRING), '~'), COALESCE(CAST(working_day_num AS STRING), '~'), COALESCE(CAST(no_of_wrkday_in_month AS STRING), '~'), COALESCE(CAST(work_day AS STRING), '~'), COALESCE(CAST(created_timestamp AS STRING), '~'), COALESCE(CAST(updated_timestamp AS STRING), '~'), COALESCE(CAST(refresh_timestamp AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_shipping_calendar')) > 0, 'Source for dim_shipping_calendar is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_shipping_calendar') AS src
ON tgt.plant_code <=> src.plant_code AND tgt.calendar_date <=> src.calendar_date AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.row_hash = src.row_hash,
    tgt.id = src.id,
    tgt.plant_code = src.plant_code,
    tgt.factory_calendar_id = src.factory_calendar_id,
    tgt.factory_calendar_description = src.factory_calendar_description,
    tgt.calendar_date = src.calendar_date,
    tgt.short_day_1 = src.short_day_1,
    tgt.work_day_indicator = src.work_day_indicator,
    tgt.status = src.status,
    tgt.next_work_day = src.next_work_day,
    tgt.short_day_2 = src.short_day_2,
    tgt.last_work_day = src.last_work_day,
    tgt.working_day_num = src.working_day_num,
    tgt.no_of_wrkday_in_month = src.no_of_wrkday_in_month,
    tgt.work_day = src.work_day,
    tgt.created_timestamp = src.created_timestamp,
    tgt.updated_timestamp = src.updated_timestamp,
    tgt.refresh_timestamp = src.refresh_timestamp,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_system = src.src_system,
    tgt.is_deleted = src.is_deleted,
    tgt.src_client = src.src_client
WHEN NOT MATCHED THEN INSERT (row_hash, id, plant_code, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, is_deleted, src_client)
  VALUES (src.row_hash, src.id, src.plant_code, src.factory_calendar_id, src.factory_calendar_description, src.calendar_date, src.short_day_1, src.work_day_indicator, src.status, src.next_work_day, src.short_day_2, src.last_work_day, src.working_day_num, src.no_of_wrkday_in_month, src.work_day, src.created_timestamp, src.updated_timestamp, src.refresh_timestamp, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_system, src.is_deleted, src.src_client)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_shipping_calendar' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar')
