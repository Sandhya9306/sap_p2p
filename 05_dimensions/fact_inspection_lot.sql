-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_inspection_lot
-- MAGIC **Quality inspection lots**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per inspection lot |
-- MAGIC | Match key | inspection_lot_id + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 27 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | inspection_lot_header, object_status, usage_decision |
-- MAGIC | Columns still NULL (rule to confirm) | inspection_status_desc, days_open, is_due_today_flag, is_late_flag, vendor_code, po_number, po_line_number, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot') (
  inspection_lot_id STRING,
  object_number STRING,
  lot_created_date DATE,
  due_date DATE,
  inspection_status_code STRING,
  inspection_status_desc STRING,
  material_number STRING,
  plant_code STRING,
  inspection_origin_code STRING,
  days_open INT,
  is_due_today_flag STRING,
  is_late_flag STRING,
  vendor_key BIGINT,
  material_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  vendor_code STRING,
  po_number STRING,
  po_line_number STRING,
  usage_decision_code STRING,
  usage_decision_date DATE,
  lot_size_qty DECIMAL(13,3),
  inspected_qty DECIMAL(13,3),
  defective_qty DECIMAL(13,3),
  accepted_qty DECIMAL(13,3),
  defect_rate DECIMAL(9,6),
  is_rejected BOOLEAN,
  lot_count INT,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_inspection_lot') (
  inspection_lot_id STRING,
  object_number STRING,
  lot_created_date DATE,
  due_date DATE,
  inspection_status_code STRING,
  inspection_status_desc STRING,
  material_number STRING,
  plant_code STRING,
  inspection_origin_code STRING,
  days_open INT,
  is_due_today_flag STRING,
  is_late_flag STRING,
  vendor_key BIGINT,
  material_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  vendor_code STRING,
  po_number STRING,
  po_line_number STRING,
  usage_decision_code STRING,
  usage_decision_date DATE,
  lot_size_qty DECIMAL(13,3),
  inspected_qty DECIMAL(13,3),
  defective_qty DECIMAL(13,3),
  accepted_qty DECIMAL(13,3),
  defect_rate DECIMAL(9,6),
  is_rejected BOOLEAN,
  lot_count INT,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_inspection_lot')
SELECT inspection_lot_id, object_number, lot_created_date, due_date, inspection_status_code, inspection_status_desc, material_number, plant_code, inspection_origin_code, days_open, is_due_today_flag, is_late_flag, vendor_key, material_key, material_plant_key, plant_key, vendor_code, po_number, po_line_number, usage_decision_code, usage_decision_date, lot_size_qty, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_inspection_lot: One row per inspection lot
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): inspection_status_desc, days_open, is_due_today_flag, is_late_flag, vendor_code, po_number, po_line_number, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count
WITH base AS (
  SELECT
    b.inspection_lot_number AS inspection_lot_id,
    b.object_number AS object_number,
    b.lot_created_date AS lot_created_date,
    b.due_date AS due_date,
    s1.status_code AS inspection_status_code,
    b.material_number AS material_number,
    b.plant_code AS plant_code,
    b.inspection_origin_code AS inspection_origin_code,
    s2.vcode AS usage_decision_code,
    s2.vdatum AS usage_decision_date,
    b.lot_quantity AS lot_size_qty
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.inspection_lot_header') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code, object_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.object_status') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code AND b.object_number = s1.object_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY inspection_lot_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.usage_decision') t) x WHERE x._rn = 1) s2 ON b.inspection_lot_number = s2.inspection_lot_number
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  NULL AS inspection_status_desc,
  NULL AS days_open,
  NULL AS is_due_today_flag,
  NULL AS is_late_flag,
  NULL AS vendor_code,
  NULL AS po_number,
  NULL AS po_line_number,
  NULL AS inspected_qty,
  NULL AS defective_qty,
  NULL AS accepted_qty,
  NULL AS defect_rate,
  NULL AS is_rejected,
  NULL AS lot_count
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.inspection_lot_id ORDER BY stg.inspection_lot_id) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.inspection_lot_id AS STRING) AS inspection_lot_id,
    CAST(s.object_number AS STRING) AS object_number,
    CAST(s.lot_created_date AS DATE) AS lot_created_date,
    CAST(s.due_date AS DATE) AS due_date,
    CAST(s.inspection_status_code AS STRING) AS inspection_status_code,
    CAST(s.inspection_status_desc AS STRING) AS inspection_status_desc,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.inspection_origin_code AS STRING) AS inspection_origin_code,
    CAST(s.days_open AS INT) AS days_open,
    CAST(s.is_due_today_flag AS STRING) AS is_due_today_flag,
    CAST(s.is_late_flag AS STRING) AS is_late_flag,
    CAST(COALESCE(f12._fk, -1) AS BIGINT) AS vendor_key,
    CAST(COALESCE(f13._fk, -1) AS BIGINT) AS material_key,
    CAST(COALESCE(f14._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(COALESCE(f15._fk, -1) AS BIGINT) AS plant_key,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.po_number AS STRING) AS po_number,
    CAST(s.po_line_number AS STRING) AS po_line_number,
    CAST(s.usage_decision_code AS STRING) AS usage_decision_code,
    CAST(s.usage_decision_date AS DATE) AS usage_decision_date,
    CAST(s.lot_size_qty AS DECIMAL(13,3)) AS lot_size_qty,
    CAST(s.inspected_qty AS DECIMAL(13,3)) AS inspected_qty,
    CAST(s.defective_qty AS DECIMAL(13,3)) AS defective_qty,
    CAST(s.accepted_qty AS DECIMAL(13,3)) AS accepted_qty,
    CAST(s.defect_rate AS DECIMAL(9,6)) AS defect_rate,
    CAST(s.is_rejected AS BOOLEAN) AS is_rejected,
    CAST(s.lot_count AS INT) AS lot_count
  FROM dedup s
  
LEFT JOIN (SELECT MIN(vendor_key) AS _fk, vendor_code AS _d_vendor_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted GROUP BY vendor_code) f12 ON s.vendor_code <=> f12._d_vendor_code  LEFT JOIN (SELECT MIN(material_key) AS _fk, material_number AS _d_material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted GROUP BY material_number) f13 ON s.material_number <=> f13._d_material_number  LEFT JOIN (SELECT MIN(material_plant_key) AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted GROUP BY material_number, plant_code) f14 ON s.material_number <=> f14._d_material_number AND s.plant_code <=> f14._d_plant_code  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f15 ON s.plant_code <=> f15._d_plant_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(object_number AS STRING), '~'), COALESCE(CAST(lot_created_date AS STRING), '~'), COALESCE(CAST(due_date AS STRING), '~'), COALESCE(CAST(inspection_status_code AS STRING), '~'), COALESCE(CAST(inspection_status_desc AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(inspection_origin_code AS STRING), '~'), COALESCE(CAST(days_open AS STRING), '~'), COALESCE(CAST(is_due_today_flag AS STRING), '~'), COALESCE(CAST(is_late_flag AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(material_plant_key AS STRING), '~'), COALESCE(CAST(plant_key AS STRING), '~'), COALESCE(CAST(vendor_code AS STRING), '~'), COALESCE(CAST(po_number AS STRING), '~'), COALESCE(CAST(po_line_number AS STRING), '~'), COALESCE(CAST(usage_decision_code AS STRING), '~'), COALESCE(CAST(usage_decision_date AS STRING), '~'), COALESCE(CAST(lot_size_qty AS STRING), '~'), COALESCE(CAST(inspected_qty AS STRING), '~'), COALESCE(CAST(defective_qty AS STRING), '~'), COALESCE(CAST(accepted_qty AS STRING), '~'), COALESCE(CAST(defect_rate AS STRING), '~'), COALESCE(CAST(is_rejected AS STRING), '~'), COALESCE(CAST(lot_count AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_inspection_lot')) > 0, 'Source for fact_inspection_lot is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_inspection_lot') AS src
ON tgt.inspection_lot_id <=> src.inspection_lot_id AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.inspection_lot_id = src.inspection_lot_id,
    tgt.object_number = src.object_number,
    tgt.lot_created_date = src.lot_created_date,
    tgt.due_date = src.due_date,
    tgt.inspection_status_code = src.inspection_status_code,
    tgt.inspection_status_desc = src.inspection_status_desc,
    tgt.material_number = src.material_number,
    tgt.plant_code = src.plant_code,
    tgt.inspection_origin_code = src.inspection_origin_code,
    tgt.days_open = src.days_open,
    tgt.is_due_today_flag = src.is_due_today_flag,
    tgt.is_late_flag = src.is_late_flag,
    tgt.vendor_key = src.vendor_key,
    tgt.material_key = src.material_key,
    tgt.material_plant_key = src.material_plant_key,
    tgt.plant_key = src.plant_key,
    tgt.vendor_code = src.vendor_code,
    tgt.po_number = src.po_number,
    tgt.po_line_number = src.po_line_number,
    tgt.usage_decision_code = src.usage_decision_code,
    tgt.usage_decision_date = src.usage_decision_date,
    tgt.lot_size_qty = src.lot_size_qty,
    tgt.inspected_qty = src.inspected_qty,
    tgt.defective_qty = src.defective_qty,
    tgt.accepted_qty = src.accepted_qty,
    tgt.defect_rate = src.defect_rate,
    tgt.is_rejected = src.is_rejected,
    tgt.lot_count = src.lot_count,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (inspection_lot_id, object_number, lot_created_date, due_date, inspection_status_code, inspection_status_desc, material_number, plant_code, inspection_origin_code, days_open, is_due_today_flag, is_late_flag, vendor_key, material_key, material_plant_key, plant_key, vendor_code, po_number, po_line_number, usage_decision_code, usage_decision_date, lot_size_qty, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.inspection_lot_id, src.object_number, src.lot_created_date, src.due_date, src.inspection_status_code, src.inspection_status_desc, src.material_number, src.plant_code, src.inspection_origin_code, src.days_open, src.is_due_today_flag, src.is_late_flag, src.vendor_key, src.material_key, src.material_plant_key, src.plant_key, src.vendor_code, src.po_number, src.po_line_number, src.usage_decision_code, src.usage_decision_date, src.lot_size_qty, src.inspected_qty, src.defective_qty, src.accepted_qty, src.defect_rate, src.is_rejected, src.lot_count, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_inspection_lot' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot')
