-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_forecast_model
-- MAGIC **How each forecast is calculated (forecast model and period bucket)**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_forecast_model`: How each forecast is calculated (forecast model and period bucket) |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per forecast model code |
-- MAGIC | Surrogate key | `forecast_model_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `forecast_model_code` + `src_client` |
-- MAGIC | Readable primary key | forecast_model_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 4 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `material_plant (MARC)` (MARC): Forecast model (PRMOD) and period indicator (PERKZ) per material and plant<br>`domain_text (DD07T)` (DD07T (domain PRMOD)): Text of each forecast model code<br>`forecast_parameters (PROP)` (PROP): Forecast model (PRMOD) and forecast parameters of each forecast run |
-- MAGIC | Used by facts | `fact_demand_forecast` |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 30 Forecast accuracy (WAPE-based) (slicer)<br>32 Forecast bias (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name |
-- MAGIC | Modelling note | Small look-up dimension for forecast models. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
-- MAGIC 3. builds the rows from Silver (with the row hash) inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. runs the MERGE (rules below)
-- MAGIC 6. shows the checks
-- MAGIC
-- MAGIC **MERGE rules**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | MATCHED, changed | key found and `row_hash` differs, or the row was soft-deleted | Update the row; `dw_insert_timestamp` never changes, `dw_update_timestamp` and `dw_batch_id` are set |
-- MAGIC | MATCHED, unchanged | key found and nothing differs | No action |
-- MAGIC | NOT MATCHED | key not in the table | Insert the row |
-- MAGIC | NOT MATCHED BY SOURCE | row in the table, not in Silver | Soft delete: `is_deleted = true`, always; never a physical delete |
-- MAGIC
-- MAGIC Parameters: `catalog`, `silver_schema`, `gold_schema`, `load_mode` (full | incremental), `overlap_days`, `client`, `run_id`, `date_from`, `date_to`.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Column dictionary
-- MAGIC
-- MAGIC One row per column of the table: type, role, where it comes from (Silver table and SAP field) and the rule. Audit columns are listed at the end.
-- MAGIC
-- MAGIC | Column | Type | Role | Source (Silver table / SAP field) | Rule / meaning |
-- MAGIC |---|---|---|---|---|
-- MAGIC | `forecast_model_key` | BIGINT | SK | generated | Surrogate key; facts join on it |
-- MAGIC | `forecast_model_primary_key` | STRING | BK | calculated / MARC.PRMOD | Natural key as text |
-- MAGIC | `forecast_model_code` | STRING | BK | forecast_parameters (PROP); material_plant (MARC) / PROP.PRMOD; MARC.PRMOD as fallback | Forecast model code |
-- MAGIC | `forecast_model_name` | STRING |  | domain text (DD07T) / DD07T.DDTEXT for domain PRMOD | Forecast model name |
-- MAGIC | `forecast_model_family` | STRING |  | calculated / mapping in gold (confirm) | Model family, easier to compare than the SAP codes |
-- MAGIC | `period_indicator_code` | STRING |  | material_plant (MARC) / MARC.PERKZ | Period bucket of the forecast |
-- MAGIC | `period_indicator_name` | STRING |  | calculated / CASE on period indicator | Period bucket name |
-- MAGIC | `row_hash` | STRING | Hash key | calculated | SHA-256 of the attribute columns, used to detect a change |
-- MAGIC | `src_system`, `src_client` | STRING | Audit | constant 'SAP' / widget `client` | Source system and SAP client (MANDT) |
-- MAGIC | `dw_insert_timestamp` | TIMESTAMP | Audit | load time | When the row was first loaded; never changes |
-- MAGIC | `dw_update_timestamp`, `dw_batch_id` | TIMESTAMP, STRING | Audit | load time / widget `run_id` | Last change of the row and the batch that did it |
-- MAGIC | `is_deleted` | BOOLEAN | Audit | soft delete | true when the source row is gone (never physically deleted) |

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

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') (forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS forecast_model_key, '-1' AS forecast_model_primary_key, '-1' AS forecast_model_code, 'Unknown' AS forecast_model_name, 'Unknown' AS forecast_model_family, 'Unknown' AS period_indicator_code, 'Unknown' AS period_indicator_name, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS forecast_model_key, '-2' AS forecast_model_primary_key, '-2' AS forecast_model_code, 'Not applicable' AS forecast_model_name, 'Not applicable' AS forecast_model_family, 'Not applicable' AS period_indicator_code, 'Not applicable' AS period_indicator_name, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') t WHERE t.forecast_model_key = u.forecast_model_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant')) > 0, 'Silver source material_plant for dim_forecast_model is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') AS tgt
USING (
/* source:begin */
SELECT forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_forecast_model: One row per forecast model code
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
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
/* source:end */
) AS src
ON tgt.forecast_model_code <=> src.forecast_model_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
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
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (forecast_model_key, forecast_model_primary_key, forecast_model_code, forecast_model_name, forecast_model_family, period_indicator_code, period_indicator_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.forecast_model_key, src.forecast_model_primary_key, src.forecast_model_code, src.forecast_model_name, src.forecast_model_family, src.period_indicator_code, src.period_indicator_name, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.forecast_model_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_forecast_model' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN forecast_model_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model')
