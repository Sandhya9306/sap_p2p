-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_cost_center
-- MAGIC **Which cost center the purchase is charged to**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per controlling area + cost center (cost_center) |
-- MAGIC | Match key | cost_center, controlling_area + src_client |
-- MAGIC | Surrogate key | cost_center_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 7 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | cost_center_master, cost_center_text, po_account_assignment |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') (
  cost_center_key BIGINT,
  cost_center_primary_key STRING,
  cost_center STRING,
  controlling_area STRING,
  cost_center_name STRING,
  company_code STRING,
  responsible_person STRING,
  cost_center_category STRING,
  hierarchy_group STRING,
  valid_from DATE,
  valid_to DATE,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cost_center') (
  cost_center_key BIGINT,
  cost_center_primary_key STRING,
  cost_center STRING,
  controlling_area STRING,
  cost_center_name STRING,
  company_code STRING,
  responsible_person STRING,
  cost_center_category STRING,
  hierarchy_group STRING,
  valid_from DATE,
  valid_to DATE,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') (cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS cost_center_key, '-1' AS cost_center_primary_key, '-1' AS cost_center, '-1' AS controlling_area, 'Unknown' AS cost_center_name, 'Unknown' AS company_code, 'Unknown' AS responsible_person, 'Unknown' AS cost_center_category, 'Unknown' AS hierarchy_group, CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_to, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS cost_center_key, '-2' AS cost_center_primary_key, '-2' AS cost_center, '-2' AS controlling_area, 'Not applicable' AS cost_center_name, 'Not applicable' AS company_code, 'Not applicable' AS responsible_person, 'Not applicable' AS cost_center_category, 'Not applicable' AS hierarchy_group, CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_to, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') t WHERE t.cost_center_key = u.cost_center_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cost_center')
SELECT cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_cost_center: One row per controlling area + cost center (cost_center)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
WITH base AS (
  SELECT
    b.cost_center AS cost_center,
    b.controlling_area AS controlling_area,
    s1.cost_center_short_name AS cost_center_name,
    b.company_code AS company_code,
    b.person_responsible AS responsible_person,
    b.cost_center_category AS cost_center_category,
    b.cost_center_hierarchy_group AS hierarchy_group,
    b.valid_from_date AS valid_from,
    b.valid_to_date AS valid_to
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cost_center_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, controlling_area, cost_center, valid_to_date ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cost_center_text') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.controlling_area = s1.controlling_area AND b.cost_center = s1.cost_center AND b.valid_to_date = s1.valid_to_date
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', cost_center, controlling_area) AS cost_center_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.cost_center, stg.controlling_area ORDER BY stg.cost_center) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.cost_center_key, (SELECT COALESCE(MAX(cost_center_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center')) + ROW_NUMBER() OVER (PARTITION BY (e.cost_center_key IS NULL) ORDER BY s.cost_center, s.controlling_area)) AS BIGINT) AS cost_center_key,
    CAST(s.cost_center_primary_key AS STRING) AS cost_center_primary_key,
    CAST(s.cost_center AS STRING) AS cost_center,
    CAST(s.controlling_area AS STRING) AS controlling_area,
    CAST(s.cost_center_name AS STRING) AS cost_center_name,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.responsible_person AS STRING) AS responsible_person,
    CAST(s.cost_center_category AS STRING) AS cost_center_category,
    CAST(s.hierarchy_group AS STRING) AS hierarchy_group,
    CAST(s.valid_from AS DATE) AS valid_from,
    CAST(s.valid_to AS DATE) AS valid_to
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') e ON e.cost_center <=> s.cost_center AND e.controlling_area <=> s.controlling_area AND e.cost_center_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(cost_center_name AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(responsible_person AS STRING), '~'), COALESCE(CAST(cost_center_category AS STRING), '~'), COALESCE(CAST(hierarchy_group AS STRING), '~'), COALESCE(CAST(valid_from AS STRING), '~'), COALESCE(CAST(valid_to AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cost_center')) > 0, 'Source for dim_cost_center is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_cost_center') AS src
ON tgt.cost_center <=> src.cost_center AND tgt.controlling_area <=> src.controlling_area AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.cost_center_key = src.cost_center_key,
    tgt.cost_center_primary_key = src.cost_center_primary_key,
    tgt.cost_center = src.cost_center,
    tgt.controlling_area = src.controlling_area,
    tgt.cost_center_name = src.cost_center_name,
    tgt.company_code = src.company_code,
    tgt.responsible_person = src.responsible_person,
    tgt.cost_center_category = src.cost_center_category,
    tgt.hierarchy_group = src.hierarchy_group,
    tgt.valid_from = src.valid_from,
    tgt.valid_to = src.valid_to,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.cost_center_key, src.cost_center_primary_key, src.cost_center, src.controlling_area, src.cost_center_name, src.company_code, src.responsible_person, src.cost_center_category, src.hierarchy_group, src.valid_from, src.valid_to, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.cost_center_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_cost_center' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN cost_center_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center')
