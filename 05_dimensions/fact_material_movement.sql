-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_material_movement
-- MAGIC **Material movements: receipts, issues and consumption**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per material document item (MATDOC: material document + year + item) |
-- MAGIC | Match key | movement_primary_key + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 38 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_document, movement_type_text, dim_material_plant (standard price for movement value) |
-- MAGIC | Columns still NULL (rule to confirm) | movement_count, is_consumption |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement') (
  movement_primary_key STRING,
  material_doc_number STRING,
  material_doc_year STRING,
  material_doc_item STRING,
  vendor_key BIGINT,
  material_key BIGINT,
  plant_key BIGINT,
  storage_allocation_key BIGINT,
  po_line_primary_key STRING,
  posting_date_key INT,
  material_plant_key BIGINT,
  posting_date DATE,
  document_date DATE,
  entry_date DATE,
  material_number STRING,
  plant_code STRING,
  storage_location_code STRING,
  vendor_code STRING,
  movement_type STRING,
  movement_type_desc STRING,
  debit_credit_indicator STRING,
  stock_type STRING,
  po_number STRING,
  po_line_number STRING,
  reason_code STRING,
  batch_number STRING,
  cost_center STRING,
  quantity_uom STRING,
  quantity DECIMAL(13,3),
  movement_value DECIMAL(15,2),
  signed_quantity DECIMAL(13,3),
  receipt_quantity DECIMAL(13,3),
  consumption_quantity DECIMAL(13,3),
  consumption_value DECIMAL(15,2),
  movement_count INT,
  is_goods_receipt BOOLEAN,
  is_goods_issue BOOLEAN,
  is_consumption BOOLEAN,
  is_return BOOLEAN,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_movement') (
  movement_primary_key STRING,
  material_doc_number STRING,
  material_doc_year STRING,
  material_doc_item STRING,
  vendor_key BIGINT,
  material_key BIGINT,
  plant_key BIGINT,
  storage_allocation_key BIGINT,
  po_line_primary_key STRING,
  posting_date_key INT,
  material_plant_key BIGINT,
  posting_date DATE,
  document_date DATE,
  entry_date DATE,
  material_number STRING,
  plant_code STRING,
  storage_location_code STRING,
  vendor_code STRING,
  movement_type STRING,
  movement_type_desc STRING,
  debit_credit_indicator STRING,
  stock_type STRING,
  po_number STRING,
  po_line_number STRING,
  reason_code STRING,
  batch_number STRING,
  cost_center STRING,
  quantity_uom STRING,
  quantity DECIMAL(13,3),
  movement_value DECIMAL(15,2),
  signed_quantity DECIMAL(13,3),
  receipt_quantity DECIMAL(13,3),
  consumption_quantity DECIMAL(13,3),
  consumption_value DECIMAL(15,2),
  movement_count INT,
  is_goods_receipt BOOLEAN,
  is_goods_issue BOOLEAN,
  is_consumption BOOLEAN,
  is_return BOOLEAN,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_movement')
SELECT movement_primary_key, material_doc_number, material_doc_year, material_doc_item, vendor_key, material_key, plant_key, storage_allocation_key, po_line_primary_key, posting_date_key, material_plant_key, posting_date, document_date, entry_date, material_number, plant_code, storage_location_code, vendor_code, movement_type, movement_type_desc, debit_credit_indicator, stock_type, po_number, po_line_number, reason_code, batch_number, cost_center, quantity_uom, quantity, movement_value, signed_quantity, receipt_quantity, consumption_quantity, consumption_value, movement_count, is_goods_receipt, is_goods_issue, is_consumption, is_return, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_material_movement: One row per material document item (MATDOC: material document + year + item)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): movement_count, is_consumption
WITH base AS (
  SELECT
    b.mblnr AS material_doc_number,
    b.mjahr AS material_doc_year,
    b.zeile AS material_doc_item,
    b.posting_date AS posting_date,
    b.document_date AS document_date,
    b.entry_date AS entry_date,
    b.matnr AS material_number,
    b.plant_code AS plant_code,
    b.storage_location_code AS storage_location_code,
    b.vendor_code AS vendor_code,
    b.movement_type AS movement_type,
    s1.movement_type_text AS movement_type_desc,
    b.shkzg AS debit_credit_indicator,
    b.insmk AS stock_type,
    b.po_number AS po_number,
    b.po_line_number AS po_line_number,
    b.grund AS reason_code,
    b.charg AS batch_number,
    b.kostl AS cost_center,
    b.base_uom AS quantity_uom,
    b.quantity AS quantity,
    b.amount_local_currency AS movement_value
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_document') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY movement_type, sobkz, kzbew, kzzug, kzvbr ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.movement_type_text') t) x WHERE x._rn = 1) s1 ON b.movement_type = s1.movement_type AND b.sobkz = s1.sobkz AND b.kzbew = s1.kzbew AND b.kzzug = s1.kzzug AND b.kzvbr = s1.kzvbr
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  CONCAT(material_doc_number, ':', material_doc_year, ':', material_doc_item) AS movement_primary_key,
  CONCAT_WS(':', material_doc_number, material_doc_year, material_doc_item) AS po_line_primary_key,
  COALESCE(CAST(date_format(posting_date,'yyyyMMdd') AS INT),0) AS posting_date_key,
  CASE WHEN debit_credit_indicator = 'H' THEN -quantity ELSE quantity END AS signed_quantity,
  NULL AS movement_count,
  CASE WHEN movement_type = 101 THEN 1 ELSE 0 END AS is_goods_receipt,
  CASE WHEN debit_credit_indicator = 'H' THEN 1 ELSE 0 END AS is_goods_issue,
  NULL AS is_consumption,
  CASE WHEN movement_type IN (102, 122) THEN 1 ELSE 0 END AS is_return,
  CASE WHEN is_goods_receipt = 1 THEN signed_quantity ELSE 0 END AS receipt_quantity,
  CASE WHEN is_consumption = 1 THEN quantity ELSE 0 END AS consumption_quantity,
  CASE WHEN is_consumption = 1 THEN movement_value ELSE 0 END AS consumption_value
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.movement_primary_key ORDER BY stg.movement_primary_key) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.movement_primary_key AS STRING) AS movement_primary_key,
    CAST(s.material_doc_number AS STRING) AS material_doc_number,
    CAST(s.material_doc_year AS STRING) AS material_doc_year,
    CAST(s.material_doc_item AS STRING) AS material_doc_item,
    CAST(COALESCE(f4._fk, -1) AS BIGINT) AS vendor_key,
    CAST(COALESCE(f5._fk, -1) AS BIGINT) AS material_key,
    CAST(COALESCE(f6._fk, -1) AS BIGINT) AS plant_key,
    CAST(COALESCE(f7._fk, -1) AS BIGINT) AS storage_allocation_key,
    CAST(s.po_line_primary_key AS STRING) AS po_line_primary_key,
    CAST(s.posting_date_key AS INT) AS posting_date_key,
    CAST(COALESCE(f10._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(s.posting_date AS DATE) AS posting_date,
    CAST(s.document_date AS DATE) AS document_date,
    CAST(s.entry_date AS DATE) AS entry_date,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.storage_location_code AS STRING) AS storage_location_code,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.movement_type AS STRING) AS movement_type,
    CAST(s.movement_type_desc AS STRING) AS movement_type_desc,
    CAST(s.debit_credit_indicator AS STRING) AS debit_credit_indicator,
    CAST(s.stock_type AS STRING) AS stock_type,
    CAST(s.po_number AS STRING) AS po_number,
    CAST(s.po_line_number AS STRING) AS po_line_number,
    CAST(s.reason_code AS STRING) AS reason_code,
    CAST(s.batch_number AS STRING) AS batch_number,
    CAST(s.cost_center AS STRING) AS cost_center,
    CAST(s.quantity_uom AS STRING) AS quantity_uom,
    CAST(s.quantity AS DECIMAL(13,3)) AS quantity,
    CAST(s.movement_value AS DECIMAL(15,2)) AS movement_value,
    CAST(s.signed_quantity AS DECIMAL(13,3)) AS signed_quantity,
    CAST(s.receipt_quantity AS DECIMAL(13,3)) AS receipt_quantity,
    CAST(s.consumption_quantity AS DECIMAL(13,3)) AS consumption_quantity,
    CAST(s.consumption_value AS DECIMAL(15,2)) AS consumption_value,
    CAST(s.movement_count AS INT) AS movement_count,
    CAST(s.is_goods_receipt AS BOOLEAN) AS is_goods_receipt,
    CAST(s.is_goods_issue AS BOOLEAN) AS is_goods_issue,
    CAST(s.is_consumption AS BOOLEAN) AS is_consumption,
    CAST(s.is_return AS BOOLEAN) AS is_return
  FROM dedup s
  
LEFT JOIN (SELECT MIN(vendor_key) AS _fk, vendor_code AS _d_vendor_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted GROUP BY vendor_code) f4 ON s.vendor_code <=> f4._d_vendor_code  LEFT JOIN (SELECT MIN(material_key) AS _fk, material_number AS _d_material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted GROUP BY material_number) f5 ON s.material_number <=> f5._d_material_number  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f6 ON s.plant_code <=> f6._d_plant_code  LEFT JOIN (SELECT MIN(storage_allocation_key) AS _fk, plant_code AS _d_plant_code, storage_location_code AS _d_storage_location_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') WHERE NOT is_deleted GROUP BY plant_code, storage_location_code) f7 ON s.plant_code <=> f7._d_plant_code AND s.storage_location_code <=> f7._d_storage_location_code  LEFT JOIN (SELECT MIN(material_plant_key) AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted GROUP BY material_number, plant_code) f10 ON s.material_number <=> f10._d_material_number AND s.plant_code <=> f10._d_plant_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(material_doc_number AS STRING), '~'), COALESCE(CAST(material_doc_year AS STRING), '~'), COALESCE(CAST(material_doc_item AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(plant_key AS STRING), '~'), COALESCE(CAST(storage_allocation_key AS STRING), '~'), COALESCE(CAST(po_line_primary_key AS STRING), '~'), COALESCE(CAST(posting_date_key AS STRING), '~'), COALESCE(CAST(material_plant_key AS STRING), '~'), COALESCE(CAST(posting_date AS STRING), '~'), COALESCE(CAST(document_date AS STRING), '~'), COALESCE(CAST(entry_date AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(storage_location_code AS STRING), '~'), COALESCE(CAST(vendor_code AS STRING), '~'), COALESCE(CAST(movement_type AS STRING), '~'), COALESCE(CAST(movement_type_desc AS STRING), '~'), COALESCE(CAST(debit_credit_indicator AS STRING), '~'), COALESCE(CAST(stock_type AS STRING), '~'), COALESCE(CAST(po_number AS STRING), '~'), COALESCE(CAST(po_line_number AS STRING), '~'), COALESCE(CAST(reason_code AS STRING), '~'), COALESCE(CAST(batch_number AS STRING), '~'), COALESCE(CAST(cost_center AS STRING), '~'), COALESCE(CAST(quantity_uom AS STRING), '~'), COALESCE(CAST(quantity AS STRING), '~'), COALESCE(CAST(movement_value AS STRING), '~'), COALESCE(CAST(signed_quantity AS STRING), '~'), COALESCE(CAST(receipt_quantity AS STRING), '~'), COALESCE(CAST(consumption_quantity AS STRING), '~'), COALESCE(CAST(consumption_value AS STRING), '~'), COALESCE(CAST(movement_count AS STRING), '~'), COALESCE(CAST(is_goods_receipt AS STRING), '~'), COALESCE(CAST(is_goods_issue AS STRING), '~'), COALESCE(CAST(is_consumption AS STRING), '~'), COALESCE(CAST(is_return AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_movement')) > 0, 'Source for fact_material_movement is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_material_movement') AS src
ON tgt.movement_primary_key <=> src.movement_primary_key AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.movement_primary_key = src.movement_primary_key,
    tgt.material_doc_number = src.material_doc_number,
    tgt.material_doc_year = src.material_doc_year,
    tgt.material_doc_item = src.material_doc_item,
    tgt.vendor_key = src.vendor_key,
    tgt.material_key = src.material_key,
    tgt.plant_key = src.plant_key,
    tgt.storage_allocation_key = src.storage_allocation_key,
    tgt.po_line_primary_key = src.po_line_primary_key,
    tgt.posting_date_key = src.posting_date_key,
    tgt.material_plant_key = src.material_plant_key,
    tgt.posting_date = src.posting_date,
    tgt.document_date = src.document_date,
    tgt.entry_date = src.entry_date,
    tgt.material_number = src.material_number,
    tgt.plant_code = src.plant_code,
    tgt.storage_location_code = src.storage_location_code,
    tgt.vendor_code = src.vendor_code,
    tgt.movement_type = src.movement_type,
    tgt.movement_type_desc = src.movement_type_desc,
    tgt.debit_credit_indicator = src.debit_credit_indicator,
    tgt.stock_type = src.stock_type,
    tgt.po_number = src.po_number,
    tgt.po_line_number = src.po_line_number,
    tgt.reason_code = src.reason_code,
    tgt.batch_number = src.batch_number,
    tgt.cost_center = src.cost_center,
    tgt.quantity_uom = src.quantity_uom,
    tgt.quantity = src.quantity,
    tgt.movement_value = src.movement_value,
    tgt.signed_quantity = src.signed_quantity,
    tgt.receipt_quantity = src.receipt_quantity,
    tgt.consumption_quantity = src.consumption_quantity,
    tgt.consumption_value = src.consumption_value,
    tgt.movement_count = src.movement_count,
    tgt.is_goods_receipt = src.is_goods_receipt,
    tgt.is_goods_issue = src.is_goods_issue,
    tgt.is_consumption = src.is_consumption,
    tgt.is_return = src.is_return,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (movement_primary_key, material_doc_number, material_doc_year, material_doc_item, vendor_key, material_key, plant_key, storage_allocation_key, po_line_primary_key, posting_date_key, material_plant_key, posting_date, document_date, entry_date, material_number, plant_code, storage_location_code, vendor_code, movement_type, movement_type_desc, debit_credit_indicator, stock_type, po_number, po_line_number, reason_code, batch_number, cost_center, quantity_uom, quantity, movement_value, signed_quantity, receipt_quantity, consumption_quantity, consumption_value, movement_count, is_goods_receipt, is_goods_issue, is_consumption, is_return, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.movement_primary_key, src.material_doc_number, src.material_doc_year, src.material_doc_item, src.vendor_key, src.material_key, src.plant_key, src.storage_allocation_key, src.po_line_primary_key, src.posting_date_key, src.material_plant_key, src.posting_date, src.document_date, src.entry_date, src.material_number, src.plant_code, src.storage_location_code, src.vendor_code, src.movement_type, src.movement_type_desc, src.debit_credit_indicator, src.stock_type, src.po_number, src.po_line_number, src.reason_code, src.batch_number, src.cost_center, src.quantity_uom, src.quantity, src.movement_value, src.signed_quantity, src.receipt_quantity, src.consumption_quantity, src.consumption_value, src.movement_count, src.is_goods_receipt, src.is_goods_issue, src.is_consumption, src.is_return, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_material_movement' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN storage_allocation_key = -1 THEN 1 ELSE 0 END) AS storage_allocation_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement')
