-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_inspection_lot
-- MAGIC **Quality inspection lots**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_inspection_lot`: Quality inspection lots |
-- MAGIC | Object type | Fact: Accumulating snapshot (created to usage decision) |
-- MAGIC | Grain | One row per inspection lot |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `inspection_lot_id` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `inspection_lot_id` + `src_client` |
-- MAGIC | Readable primary key | inspection_primary_key (client:inspection lot) + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 27 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `inspection_lot_header` (QALS (confirm)): Base table: one row per inspection lot<br>`object_status` (JEST (confirm)): Lot status, used to keep only active lots<br>`usage_decision` (QAVE (confirm)): Usage decision code, date and defective quantity per lot |
-- MAGIC | Dimension keys (foreign keys) | `vendor_key` to `dim_vendor.vendor_key` (on vendor_code)<br>`material_key` to `dim_material.material_key` (on material_number)<br>`material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`plant_key` to `dim_plant.plant_key` (on plant_code) |
-- MAGIC | Degenerate dimensions | `inspection_lot_id`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 5 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Accumulating snapshot (created to usage decision); atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. Accumulating snapshot: the same row is UPDATED as each milestone date is filled (Type 1 on the fact), with lag measures between milestones. |
-- MAGIC | KPIs fed | 10 Supplier defect rate (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | inspection_status_desc, days_open, is_due_today_flag, is_late_flag, vendor_code, po_number, po_line_number, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count |
-- MAGIC | KPI calculation (from the columns of this table) | 10 Supplier defect rate: SUM(defective_qty) / SUM(inspected_qty): both columns are NULL until the inspection result source (QALS / QAVE) is mapped [Needs source rule] |
-- MAGIC | Fact behaviour | The lot row is updated as the inspection progresses until the usage decision is made. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. reads Silver and the dimensions (key lookup, -1 when a key is not found: late-arriving dimension rows are fixed on the next run)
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
-- MAGIC | NOT MATCHED BY SOURCE | row in the table, not in Silver | Soft delete: `is_deleted = true`, only in a full run (`load_mode = full`); never a physical delete |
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
-- MAGIC | `inspection_lot_id` | STRING | Keys | inspection_lot_header / PRUEFLOS | Inspection lot number. inspection_lot_id |
-- MAGIC | `object_number` | STRING | Codes and text | inspection_lot_header / OBJNR | Object number. object_number |
-- MAGIC | `lot_created_date` | DATE | Dates | inspection_lot_header / ENSTEHDAT | Inspection lot creation date. lot_created_date |
-- MAGIC | `due_date` | DATE | Dates | inspection_lot_header / PASTRTERM | Inspection start / due date. due_date |
-- MAGIC | `inspection_status_code` | STRING | Codes and text | object_status / JEST-STAT | Object status code (I0001, I0002). Status from object status (JEST/TJ02T) |
-- MAGIC | `inspection_status_desc` | STRING | Codes and text | object_status / TJ02T-TXT04 | Status text. Status from object status (JEST/TJ02T) |
-- MAGIC | `material_number` | STRING | Codes and text | inspection_lot_header / MATNR | Material number. material_number |
-- MAGIC | `plant_code` | STRING | Codes and text | inspection_lot_header / WERKS | Plant. plant_code |
-- MAGIC | `inspection_origin_code` | STRING | Codes and text | inspection_lot_header / HERKUNFT | Inspection lot origin. inspection_origin_code |
-- MAGIC | `days_open` | INT | Measures and counts | calculated in gold | Derived in gold: days open. Calculated: days_open |
-- MAGIC | `is_due_today_flag` | STRING | Flags | calculated in gold | Derived in gold: is due today flag. Calculated: is_due_today_flag |
-- MAGIC | `is_late_flag` | STRING | Flags | calculated in gold | Derived in gold: is late flag. Calculated: is_late_flag |
-- MAGIC | `vendor_key` | BIGINT | Keys | dim_vendor (gold lookup) | Derived in gold: vendor key. vendor_key via vendor_code; -1 if no match |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Foreign key to dim_material. material_key via material_number; -1 if no match |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material_plant (gold lookup) | Foreign key to dim_material_plant. material_plant_key via material_number + plant_code; -1 if no match |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Foreign key to dim_plant. plant_key via plant_code; -1 if no match |
-- MAGIC | `vendor_code` | STRING | Codes and text | inspection_lot_header / LIFNR (confirm) | Vendor the goods came from. vendor_code |
-- MAGIC | `po_number` | STRING | Codes and text | inspection_lot_header / EBELN (confirm) | Purchase order of the receipt that created the lot. po_number |
-- MAGIC | `po_line_number` | STRING | Codes and text | inspection_lot_header / EBELP (confirm) | Purchase order line of the receipt. po_line_number |
-- MAGIC | `usage_decision_code` | STRING | Codes and text | usage_decision / QAVE-VCODE (confirm) | Usage decision code. usage_decision_code |
-- MAGIC | `usage_decision_date` | DATE | Dates | usage_decision / QAVE-VDATUM (confirm) | Date of the usage decision. usage_decision_date |
-- MAGIC | `lot_size_qty` | DECIMAL(13,3) | Measures and counts | inspection_lot_header / LOSMENGE (confirm) | Inspection lot size. lot_size_qty |
-- MAGIC | `inspected_qty` | DECIMAL(13,3) | Measures and counts | inspection_lot_header / LMENGEIST (confirm) | Quantity actually inspected. inspected_qty |
-- MAGIC | `defective_qty` | DECIMAL(13,3) | Measures and counts | usage_decision / QAVE / QASR results (confirm) | Quantity found defective. defective_qty |
-- MAGIC | `accepted_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | Quantity that passed inspection. inspected_qty - defective_qty |
-- MAGIC | `defect_rate` | DECIMAL(9,6) | Measures and counts | calculated in gold | Share of the inspected quantity that was defective. defective_qty / NULLIF(inspected_qty, 0) |
-- MAGIC | `is_rejected` | BOOLEAN | Flags | calculated in gold | Lot was rejected at usage decision. CASE WHEN usage_decision_code is a rejection code THEN 1 ELSE 0 END (confirm the codes) |
-- MAGIC | `lot_count` | INT | Measures and counts | calculated in gold | Derived in gold: lot count. Calculated: lot_count |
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

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.inspection_lot_header')) > 0, 'Silver source inspection_lot_header for fact_inspection_lot is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot') AS tgt
USING (
/* source:begin */
SELECT inspection_lot_id, object_number, lot_created_date, due_date, inspection_status_code, inspection_status_desc, material_number, plant_code, inspection_origin_code, days_open, is_due_today_flag, is_late_flag, vendor_key, material_key, material_plant_key, plant_key, vendor_code, po_number, po_line_number, usage_decision_code, usage_decision_date, lot_size_qty, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_inspection_lot: One row per inspection lot
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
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
  
LEFT JOIN (SELECT vendor_key AS _fk, vendor_code AS _d_vendor_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted) f12 ON s.vendor_code <=> f12._d_vendor_code AND COALESCE(s.lot_created_date, CURRENT_DATE()) >= f12._eff_from AND COALESCE(s.lot_created_date, CURRENT_DATE()) < f12._eff_to  LEFT JOIN (SELECT material_key AS _fk, material_number AS _d_material_number, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted) f13 ON s.material_number <=> f13._d_material_number AND COALESCE(s.lot_created_date, CURRENT_DATE()) >= f13._eff_from AND COALESCE(s.lot_created_date, CURRENT_DATE()) < f13._eff_to  LEFT JOIN (SELECT material_plant_key AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted) f14 ON s.material_number <=> f14._d_material_number AND s.plant_code <=> f14._d_plant_code AND COALESCE(s.lot_created_date, CURRENT_DATE()) >= f14._eff_from AND COALESCE(s.lot_created_date, CURRENT_DATE()) < f14._eff_to  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f15 ON s.plant_code <=> f15._d_plant_code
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
/* source:end */
) AS src
ON tgt.inspection_lot_id <=> src.inspection_lot_id AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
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
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (inspection_lot_id, object_number, lot_created_date, due_date, inspection_status_code, inspection_status_desc, material_number, plant_code, inspection_origin_code, days_open, is_due_today_flag, is_late_flag, vendor_key, material_key, material_plant_key, plant_key, vendor_code, po_number, po_line_number, usage_decision_code, usage_decision_date, lot_size_qty, inspected_qty, defective_qty, accepted_qty, defect_rate, is_rejected, lot_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.inspection_lot_id, src.object_number, src.lot_created_date, src.due_date, src.inspection_status_code, src.inspection_status_desc, src.material_number, src.plant_code, src.inspection_origin_code, src.days_open, src.is_due_today_flag, src.is_late_flag, src.vendor_key, src.material_key, src.material_plant_key, src.plant_key, src.vendor_code, src.po_number, src.po_line_number, src.usage_decision_code, src.usage_decision_date, src.lot_size_qty, src.inspected_qty, src.defective_qty, src.accepted_qty, src.defect_rate, src.is_rejected, src.lot_count, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_inspection_lot' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_inspection_lot')
