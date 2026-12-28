-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_material_stock
-- MAGIC **Current stock by material, plant and storage location**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per material + plant + storage location per snapshot date |
-- MAGIC | Match key | none (snapshot table) + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_storage_location, material_reservation, dim_material_plant (standard price, from MBEW), fact_material_movement (last movement date) |
-- MAGIC | Columns still NULL (rule to confirm) | stock_snapshot_key, snapshot_date_key, is_deletion_flagged, total_own_stock_qty, src_logsys, standard_price, stock_value, last_movement_date, is_slow_moving |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock') (
  stock_snapshot_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  snapshot_date_key INT,
  material_number STRING,
  plant_code STRING,
  storage_location_code STRING,
  maintenance_status STRING,
  is_deletion_flagged STRING,
  unrestricted_stock_qty DECIMAL(13,3),
  quality_inspection_stock_qty DECIMAL(13,3),
  blocked_stock_qty DECIMAL(13,3),
  transfer_stock_qty DECIMAL(13,3),
  restricted_stock_qty DECIMAL(13,3),
  blocked_stock_returns_qty DECIMAL(13,3),
  total_own_stock_qty DECIMAL(13,3),
  src_system STRING,
  src_logsys STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  standard_price DECIMAL(13,4),
  stock_value DECIMAL(15,2),
  open_demand_qty DECIMAL(13,3),
  last_movement_date DATE,
  days_since_last_movement INT,
  is_stockout BOOLEAN,
  is_slow_moving BOOLEAN,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_stock') (
  stock_snapshot_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  snapshot_date_key INT,
  material_number STRING,
  plant_code STRING,
  storage_location_code STRING,
  maintenance_status STRING,
  is_deletion_flagged STRING,
  unrestricted_stock_qty DECIMAL(13,3),
  quality_inspection_stock_qty DECIMAL(13,3),
  blocked_stock_qty DECIMAL(13,3),
  transfer_stock_qty DECIMAL(13,3),
  restricted_stock_qty DECIMAL(13,3),
  blocked_stock_returns_qty DECIMAL(13,3),
  total_own_stock_qty DECIMAL(13,3),
  src_system STRING,
  src_logsys STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  standard_price DECIMAL(13,4),
  stock_value DECIMAL(15,2),
  open_demand_qty DECIMAL(13,3),
  last_movement_date DATE,
  days_since_last_movement INT,
  is_stockout BOOLEAN,
  is_slow_moving BOOLEAN,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_stock')
SELECT stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_material_stock: One row per material + plant + storage location per snapshot date
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): stock_snapshot_key, snapshot_date_key, is_deletion_flagged, total_own_stock_qty, src_logsys, standard_price, stock_value, last_movement_date, is_slow_moving
WITH base AS (
  SELECT
    b.material_number AS material_number,
    b.plant_code AS plant_code,
    b.storage_location_code AS storage_location_code,
    b.maintenance_status AS maintenance_status,
    b.unrestricted_stock_qty AS unrestricted_stock_qty,
    b.quality_inspection_stock_qty AS quality_inspection_stock_qty,
    b.blocked_stock_qty AS blocked_stock_qty,
    b.transfer_stock_qty AS transfer_stock_qty,
    b.restricted_stock_qty AS restricted_stock_qty,
    b.blocked_stock_returns_qty AS blocked_stock_returns_qty,
    s1.bdmng AS open_demand_qty
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_storage_location') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_reservation') t) x WHERE x._rn = 1) s1 ON 1=1  -- TODO: confirm join keys
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  NULL AS stock_snapshot_key,
  NULL AS snapshot_date_key,
  NULL AS is_deletion_flagged,
  NULL AS total_own_stock_qty,
  NULL AS src_logsys,
  NULL AS standard_price,
  NULL AS stock_value,
  NULL AS last_movement_date,
  datediff(current_date(), last_movement_date) AS days_since_last_movement,
  CASE WHEN open_demand_qty > 0 AND unrestricted_stock_qty <= 0 THEN 1 ELSE 0 END AS is_stockout,
  NULL AS is_slow_moving
FROM base
),
dedup AS (
  SELECT * FROM stg
),
final AS (
  SELECT
    CAST(s.stock_snapshot_key AS BIGINT) AS stock_snapshot_key,
    CAST(COALESCE(f1._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(COALESCE(f2._fk, -1) AS BIGINT) AS plant_key,
    CAST(COALESCE(f3._fk, -1) AS BIGINT) AS material_key,
    CAST(s.snapshot_date_key AS INT) AS snapshot_date_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.storage_location_code AS STRING) AS storage_location_code,
    CAST(s.maintenance_status AS STRING) AS maintenance_status,
    CAST(s.is_deletion_flagged AS STRING) AS is_deletion_flagged,
    CAST(s.unrestricted_stock_qty AS DECIMAL(13,3)) AS unrestricted_stock_qty,
    CAST(s.quality_inspection_stock_qty AS DECIMAL(13,3)) AS quality_inspection_stock_qty,
    CAST(s.blocked_stock_qty AS DECIMAL(13,3)) AS blocked_stock_qty,
    CAST(s.transfer_stock_qty AS DECIMAL(13,3)) AS transfer_stock_qty,
    CAST(s.restricted_stock_qty AS DECIMAL(13,3)) AS restricted_stock_qty,
    CAST(s.blocked_stock_returns_qty AS DECIMAL(13,3)) AS blocked_stock_returns_qty,
    CAST(s.total_own_stock_qty AS DECIMAL(13,3)) AS total_own_stock_qty,
    CAST(s.src_logsys AS STRING) AS src_logsys,
    CAST(s.standard_price AS DECIMAL(13,4)) AS standard_price,
    CAST(s.stock_value AS DECIMAL(15,2)) AS stock_value,
    CAST(s.open_demand_qty AS DECIMAL(13,3)) AS open_demand_qty,
    CAST(s.last_movement_date AS DATE) AS last_movement_date,
    CAST(s.days_since_last_movement AS INT) AS days_since_last_movement,
    CAST(s.is_stockout AS BOOLEAN) AS is_stockout,
    CAST(s.is_slow_moving AS BOOLEAN) AS is_slow_moving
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_stock')) > 0, 'Source for fact_material_stock is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock') (stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted)
SELECT stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_stock')

-- COMMAND ----------

SELECT 'fact_material_stock' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')
