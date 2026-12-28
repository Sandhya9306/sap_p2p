-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_projected_stock
-- MAGIC **Projected stock by material, plant and date (MRP view)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per material + plant + projection date (MRP bucket) per MRP run date |
-- MAGIC | Match key | none (snapshot table) + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | mrp_list_header, mrp_list_element, fact_material_stock (opening stock), dim_material, dim_material_plant (safety stock), dim_plant, dim_date, fact_demand_forecast (average demand) |
-- MAGIC | Columns still NULL (rule to confirm) | projected_stock_key, projection_date_key, mrp_run_date_key, opening_stock_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, src_logsys |
-- MAGIC
-- MAGIC **What running this notebook does:** (1) creates the gold schema and this table if they do not exist, (2) (3) builds the rows from Silver (with the row hash) into a staging table in `<gold>_stage`, (4) replaces the table content, (5) shows checks.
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock') (
  projected_stock_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  projection_date_key INT,
  mrp_run_date_key INT,
  material_number STRING,
  plant_code STRING,
  mrp_controller_code STRING,
  projection_date DATE,
  mrp_run_date DATE,
  opening_stock_qty DECIMAL(13,3),
  planned_receipt_qty DECIMAL(13,3),
  planned_requirement_qty DECIMAL(13,3),
  net_movement_qty DECIMAL(13,3),
  projected_stock_qty DECIMAL(13,3),
  safety_stock_qty DECIMAL(13,3),
  excess_threshold_qty DECIMAL(13,3),
  standard_price DECIMAL(13,4),
  projected_stock_value DECIMAL(15,2),
  projection_period_count INT,
  is_projected_stockout BOOLEAN,
  is_below_safety_stock BOOLEAN,
  is_excess_stock BOOLEAN,
  src_system STRING,
  src_logsys STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_projected_stock') (
  projected_stock_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  projection_date_key INT,
  mrp_run_date_key INT,
  material_number STRING,
  plant_code STRING,
  mrp_controller_code STRING,
  projection_date DATE,
  mrp_run_date DATE,
  opening_stock_qty DECIMAL(13,3),
  planned_receipt_qty DECIMAL(13,3),
  planned_requirement_qty DECIMAL(13,3),
  net_movement_qty DECIMAL(13,3),
  projected_stock_qty DECIMAL(13,3),
  safety_stock_qty DECIMAL(13,3),
  excess_threshold_qty DECIMAL(13,3),
  standard_price DECIMAL(13,4),
  projected_stock_value DECIMAL(15,2),
  projection_period_count INT,
  is_projected_stockout BOOLEAN,
  is_below_safety_stock BOOLEAN,
  is_excess_stock BOOLEAN,
  src_system STRING,
  src_logsys STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_projected_stock')
SELECT projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_projected_stock: One row per material + plant + projection date (MRP bucket) per MRP run date
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): projected_stock_key, projection_date_key, mrp_run_date_key, opening_stock_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, src_logsys
WITH base AS (
  SELECT
    b.material_number AS material_number,
    b.plwrk AS plant_code,
    b.dispo AS mrp_controller_code,
    s1.dat00 AS projection_date,
    b.dsdat AS mrp_run_date,
    s1.mng01 AS planned_receipt_qty,
    s1.mng01 AS planned_requirement_qty
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.mrp_list_header') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY mrp_list_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.mrp_list_element') t) x WHERE x._rn = 1) s1 ON b.mrp_list_number = s1.mrp_list_number
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  NULL AS projected_stock_key,
  NULL AS projection_date_key,
  NULL AS mrp_run_date_key,
  NULL AS opening_stock_qty,
  NULL AS net_movement_qty,
  NULL AS projected_stock_qty,
  NULL AS safety_stock_qty,
  NULL AS excess_threshold_qty,
  NULL AS standard_price,
  NULL AS projected_stock_value,
  NULL AS projection_period_count,
  CASE WHEN projected_stock_qty < 0 THEN 1 ELSE 0 END AS is_projected_stockout,
  CASE WHEN projected_stock_qty < safety_stock_qty THEN 1 ELSE 0 END AS is_below_safety_stock,
  CASE WHEN projected_stock_qty > excess_threshold_qty THEN 1 ELSE 0 END AS is_excess_stock,
  NULL AS src_logsys
FROM base
),
dedup AS (
  SELECT * FROM stg
),
final AS (
  SELECT
    CAST(s.projected_stock_key AS BIGINT) AS projected_stock_key,
    CAST(COALESCE(f1._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(COALESCE(f2._fk, -1) AS BIGINT) AS plant_key,
    CAST(COALESCE(f3._fk, -1) AS BIGINT) AS material_key,
    CAST(s.projection_date_key AS INT) AS projection_date_key,
    CAST(s.mrp_run_date_key AS INT) AS mrp_run_date_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.mrp_controller_code AS STRING) AS mrp_controller_code,
    CAST(s.projection_date AS DATE) AS projection_date,
    CAST(s.mrp_run_date AS DATE) AS mrp_run_date,
    CAST(s.opening_stock_qty AS DECIMAL(13,3)) AS opening_stock_qty,
    CAST(s.planned_receipt_qty AS DECIMAL(13,3)) AS planned_receipt_qty,
    CAST(s.planned_requirement_qty AS DECIMAL(13,3)) AS planned_requirement_qty,
    CAST(s.net_movement_qty AS DECIMAL(13,3)) AS net_movement_qty,
    CAST(s.projected_stock_qty AS DECIMAL(13,3)) AS projected_stock_qty,
    CAST(s.safety_stock_qty AS DECIMAL(13,3)) AS safety_stock_qty,
    CAST(s.excess_threshold_qty AS DECIMAL(13,3)) AS excess_threshold_qty,
    CAST(s.standard_price AS DECIMAL(13,4)) AS standard_price,
    CAST(s.projected_stock_value AS DECIMAL(15,2)) AS projected_stock_value,
    CAST(s.projection_period_count AS INT) AS projection_period_count,
    CAST(s.is_projected_stockout AS BOOLEAN) AS is_projected_stockout,
    CAST(s.is_below_safety_stock AS BOOLEAN) AS is_below_safety_stock,
    CAST(s.is_excess_stock AS BOOLEAN) AS is_excess_stock,
    CAST(s.src_logsys AS STRING) AS src_logsys
  FROM dedup s
  
LEFT JOIN (SELECT MIN(material_plant_key) AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted GROUP BY material_number, plant_code) f1 ON s.material_number <=> f1._d_material_number AND s.plant_code <=> f1._d_plant_code  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f2 ON s.plant_code <=> f2._d_plant_code  LEFT JOIN (SELECT MIN(material_key) AS _fk, material_number AS _d_material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted GROUP BY material_number) f3 ON s.material_number <=> f3._d_material_number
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_projected_stock')) > 0, 'Source for fact_projected_stock is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock') (projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_projected_stock')

-- COMMAND ----------

SELECT 'fact_projected_stock' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock')
