-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_material_plant
-- MAGIC **Plant-level material data (MARC), forecast and valuation (MBEW)**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_material_plant`: Plant-level material data (MARC), forecast and valuation (MBEW) |
-- MAGIC | Object type | Dimension, SCD Type 2 |
-- MAGIC | Grain | One row per material + plant (+ valuation type where split valuation applies) |
-- MAGIC | Surrogate key | `material_plant_key` BIGINT. A new key is given to EVERY version of a material plant (MAX(key) + ROW_NUMBER()); an unchanged row keeps its key. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `material_number` + `plant_code` + `valuation_type` + `src_client` |
-- MAGIC | Readable primary key | material_plant_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 47 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `material_plant` (MARC): Planning data per plant<br>`forecast_parameters` (forecast tables): Latest forecast basic value<br>`material_valuation` (MBEW): Standard and moving average price, price control |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_supplier_invoice`, `fact_inspection_lot`, `fact_material_stock`, `fact_material_movement`, `fact_demand_forecast`, `fact_projected_stock` |
-- MAGIC | SCD type | Type 2 (full history): when the row hash changes, the current row is closed (is_current = false, effective_to_timestamp = load time) and a NEW row with a NEW surrogate key is inserted (is_current = true). |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 2 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 2 (full history: close old row, insert new row, new surrogate key); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 7 facts). |
-- MAGIC | KPIs served | 4 Purchase price variance (slicer)<br>10 Supplier defect rate (slicer)<br>11 Quality issue closure rate (slicer)<br>17 Inventory turnover (slicer)<br>18 Days inventory outstanding (slicer)<br>19 Stockout rate (slicer)<br>20 Slow-moving and obsolete stock (slicer)<br>27 Cash conversion cycle (slicer)<br>29 Total notifications (slicer)<br>30 Forecast accuracy (WAPE-based) (slicer)<br>31 Projected stock (slicer)<br>32 Forecast bias (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | material_key, mrp_type_desc, total_replenish_days, origin_plant, abc_indicator_desc, plant_material_status_desc, is_batch_mgmt_reqd, is_discontinued, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, valuation_price, material_last_changed_date |
-- MAGIC | History columns | `effective_from_timestamp`, `effective_to_timestamp` (9999-12-31 while current), `is_current`. The first version of a key starts at 1900-01-01 so old documents still find it. Later versions start at the load time of the change |
-- MAGIC | How facts find the version | Point-in-time: the fact picks the version whose effective range contains the fact's own date (posting, invoice or creation date). Snapshot facts use the load date |
-- MAGIC | Modelling note | Plant-level material data (planning, valuation, forecast parameters), shared by the stock and planning facts. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
-- MAGIC 3. builds the rows from Silver (with the row hash) inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. runs the MERGE (rules below)
-- MAGIC 6. shows the checks (one current version per key)
-- MAGIC
-- MAGIC **MERGE rules**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | MATCHED, changed | key found in the table (current row) and `row_hash` differs | Close the current version: `is_current = false`, `effective_to_timestamp` = load time |
-- MAGIC | MATCHED, back again | key found, hash same, row was soft-deleted | Reinstate: `is_deleted = false` |
-- MAGIC | MATCHED, unchanged | key found, hash same | No action |
-- MAGIC | NOT MATCHED | key not in the table, or the new version of a changed key | Insert a row with a new surrogate key, `is_current = true`, `effective_to_timestamp` = 9999-12-31 |
-- MAGIC | NOT MATCHED BY SOURCE | current row not in Silver any more | Soft delete: `is_deleted = true` (history rows and -1/-2 are skipped) |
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
-- MAGIC | `material_plant_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Stable: never reassigned |
-- MAGIC | `material_key` | BIGINT | FK | dim_material (gold lookup) | Foreign key to dim_material: the general material record |
-- MAGIC | `material_plant_primary_key` | STRING | BK | calculated / MATNR : WERKS | material_number:plant_code (:valuation_type when split valuation is used) |
-- MAGIC | `material_number` | STRING | BK | material_plant (MARC) / MARC.MATNR | Material number |
-- MAGIC | `plant_code` | STRING | BK | material_plant (MARC) / MARC.WERKS | Plant |
-- MAGIC | `valuation_type` | STRING | BK | material_valuation (MBEW) / MBEW.BWTAR | Valuation type: needed only where split valuation is used; blank otherwise |
-- MAGIC | `mrp_type` | STRING |  | material_plant (MARC) / MARC.DISMM | MRP type |
-- MAGIC | `mrp_type_desc` | STRING |  | calculated / MARC.DISMM | Description of MRP type |
-- MAGIC | `mrp_controller` | STRING |  | material_plant (MARC) / MARC.DISPO | MRP controller |
-- MAGIC | `mrp_group_code` | STRING |  | material_plant (MARC) / MARC.DISGR | MRP group |
-- MAGIC | `purchasing_group` | STRING |  | material_plant (MARC) / MARC.EKGRP | Purchasing group |
-- MAGIC | `planned_delivery_days` | DECIMAL(3, 0) |  | material_plant (MARC) / MARC.PLIFZ | Planned delivery time in days |
-- MAGIC | `gr_processing_days` | DECIMAL(3, 0) |  | material_plant (MARC) / MARC.WEBAZ | Goods receipt processing time in days |
-- MAGIC | `total_replenish_days` | DECIMAL(5, 1) |  | calculated / PLIFZ + WEBAZ | Planned delivery days plus goods receipt processing days |
-- MAGIC | `safety_stock_qty` | DECIMAL(13, 3) |  | material_plant (MARC) / MARC.EISBE | Safety stock quantity |
-- MAGIC | `reorder_point_qty` | DECIMAL(13, 3) |  | material_plant (MARC) / MARC.MINBE | Reorder point quantity |
-- MAGIC | `min_lot_size` | DECIMAL(13, 3) |  | material_plant (MARC) / MARC.BSTMI | Minimum lot size |
-- MAGIC | `max_lot_size` | DECIMAL(13, 3) |  | material_plant (MARC) / MARC.BSTMA | Maximum lot size |
-- MAGIC | `fixed_lot_size` | DECIMAL(13, 3) |  | material_plant (MARC) / MARC.BSTFE | Fixed lot size |
-- MAGIC | `special_procurement_type` | STRING |  | material_plant (MARC) / MARC.SOBSL | Special procurement type |
-- MAGIC | `procurement_type_code` | STRING |  | material_plant (MARC) / MARC.BESKZ | Procurement type (E in-house, F external) |
-- MAGIC | `origin_plant` | STRING |  | calculated / MARC.WERKS | Plant itself when procurement type = E (made in house) |
-- MAGIC | `default_storage_location` | STRING |  | material_plant (MARC) / MARC.LGPRO | Default issue storage location |
-- MAGIC | `production_storage_location` | STRING |  | material_plant (MARC) / MARC.LGFSB (confirm) | Storage location for external procurement (confirm) |
-- MAGIC | `production_supervisor` | STRING |  | material_plant (MARC) / MARC.FEVOR | Production supervisor |
-- MAGIC | `abc_indicator` | STRING |  | material_plant (MARC) / MARC.MAABC | ABC indicator |
-- MAGIC | `abc_indicator_desc` | STRING |  | calculated / MARC.MAABC | Description of ABC indicator |
-- MAGIC | `availability_check_group` | STRING |  | material_plant (MARC) / MARC.MTVFP | Availability check group |
-- MAGIC | `alternative_bom` | STRING |  | material_plant (MARC) / (confirm) | Alternative BOM selection |
-- MAGIC | `bom_usage` | STRING |  | material_plant (MARC) / (confirm) | BOM usage |
-- MAGIC | `planning_time_fence_days` | INT |  | material_plant (MARC) / MARC.FXHOR | Planning time fence in days |
-- MAGIC | `basic_value` | DECIMAL(13, 2) |  | forecast_parameters (forecast model) / (confirm) | Latest forecast basic value for the material and plant |
-- MAGIC | `plant_material_status` | STRING |  | material_plant (MARC) / MARC.MMSTA | Plant-specific material status |
-- MAGIC | `plant_material_status_desc` | STRING |  | calculated / MARC.MMSTA | Description of plant status |
-- MAGIC | `plant_status_valid_from` | DATE |  | material_plant (MARC) / MARC.MMSTD | Date the plant status is valid from |
-- MAGIC | `is_batch_mgmt_reqd` | STRING |  | calculated / MARA/MARC.XCHPF | Y when batch management is on |
-- MAGIC | `discontinuation_indicator` | STRING |  | material_plant (MARC) / MARC.KZAUS | Discontinuation indicator |
-- MAGIC | `is_discontinued` | STRING |  | calculated / MARA/MARC.KZAUS | Y when discontinuation indicator = 1 |
-- MAGIC | `discontinuation_date` | DATE |  | material_plant (MARC) / MARC.AUSDT | Discontinuation date |
-- MAGIC | `successor_material` | STRING |  | material_plant (MARC) / MARC.NFMAT | Follow-up (successor) material |
-- MAGIC | `deletion_flag_plant` | STRING |  | material_plant (MARC) / MARC.LVORM | Deletion flag at plant level |
-- MAGIC | `is_deletion_flagged` | STRING |  | calculated / MARA/MARC.LVORM | Y when flagged for deletion centrally or in the plant |
-- MAGIC | `is_hazardous_material` | STRING |  | calculated / MARA/MARC.STOFF | Y when a hazardous material number exists |
-- MAGIC | `is_qm_procurement_active` | STRING |  | calculated / MARA/MARC.QMPUR | Y when QM in procurement is active |
-- MAGIC | `qi_stock_indicator` | STRING |  | material_plant (MARC) / (confirm) | Quality inspection stock indicator |
-- MAGIC | `standard_price` | DECIMAL(13,4) |  | material_valuation (MBEW) / MBEW.STPRS | Standard price of the material in the plant |
-- MAGIC | `moving_avg_price` | DECIMAL(13,4) |  | material_valuation (MBEW) / MBEW.VERPR | Moving average price |
-- MAGIC | `price_unit` | DECIMAL(5,0) |  | material_valuation (MBEW) / MBEW.PEINH | Price unit the prices refer to |
-- MAGIC | `price_control` | STRING |  | material_valuation (MBEW) / MBEW.VPRSV | Price control: S = standard price, V = moving average |
-- MAGIC | `valuation_class` | STRING |  | material_valuation (MBEW) / MBEW.BKLAS | Valuation class |
-- MAGIC | `valuation_price` | DECIMAL(13,4) |  | calculated / STPRS or VERPR / PEINH | Unit valuation price: standard price when price control is S, otherwise the moving average |
-- MAGIC | `material_last_changed_date` | DATE |  | material_plant (MARC) / load date (sap_update_date) | Date the plant row last changed in SAP load |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') (
  material_plant_key BIGINT,
  material_key BIGINT,
  material_plant_primary_key STRING,
  material_number STRING,
  plant_code STRING,
  valuation_type STRING,
  mrp_type STRING,
  mrp_type_desc STRING,
  mrp_controller STRING,
  mrp_group_code STRING,
  purchasing_group STRING,
  planned_delivery_days DECIMAL(3, 0),
  gr_processing_days DECIMAL(3, 0),
  total_replenish_days DECIMAL(5, 1),
  safety_stock_qty DECIMAL(13, 3),
  reorder_point_qty DECIMAL(13, 3),
  min_lot_size DECIMAL(13, 3),
  max_lot_size DECIMAL(13, 3),
  fixed_lot_size DECIMAL(13, 3),
  special_procurement_type STRING,
  procurement_type_code STRING,
  origin_plant STRING,
  default_storage_location STRING,
  production_storage_location STRING,
  production_supervisor STRING,
  abc_indicator STRING,
  abc_indicator_desc STRING,
  availability_check_group STRING,
  alternative_bom STRING,
  bom_usage STRING,
  planning_time_fence_days INT,
  basic_value DECIMAL(13, 2),
  plant_material_status STRING,
  plant_material_status_desc STRING,
  plant_status_valid_from DATE,
  is_batch_mgmt_reqd STRING,
  discontinuation_indicator STRING,
  is_discontinued STRING,
  discontinuation_date DATE,
  successor_material STRING,
  deletion_flag_plant STRING,
  is_deletion_flagged STRING,
  is_hazardous_material STRING,
  is_qm_procurement_active STRING,
  qi_stock_indicator STRING,
  standard_price DECIMAL(13,4),
  moving_avg_price DECIMAL(13,4),
  price_unit DECIMAL(5,0),
  price_control STRING,
  valuation_class STRING,
  valuation_price DECIMAL(13,4),
  material_last_changed_date DATE,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN,
  effective_from_timestamp TIMESTAMP,
  effective_to_timestamp TIMESTAMP,
  is_current BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') (material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS material_plant_key, CAST(NULL AS BIGINT) AS material_key, '-1' AS material_plant_primary_key, '-1' AS material_number, '-1' AS plant_code, '-1' AS valuation_type, 'Unknown' AS mrp_type, 'Unknown' AS mrp_type_desc, 'Unknown' AS mrp_controller, 'Unknown' AS mrp_group_code, 'Unknown' AS purchasing_group, CAST(NULL AS DECIMAL(3, 0)) AS planned_delivery_days, CAST(NULL AS DECIMAL(3, 0)) AS gr_processing_days, CAST(NULL AS DECIMAL(5, 1)) AS total_replenish_days, CAST(NULL AS DECIMAL(13, 3)) AS safety_stock_qty, CAST(NULL AS DECIMAL(13, 3)) AS reorder_point_qty, CAST(NULL AS DECIMAL(13, 3)) AS min_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS max_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS fixed_lot_size, 'Unknown' AS special_procurement_type, 'Unknown' AS procurement_type_code, 'Unknown' AS origin_plant, 'Unknown' AS default_storage_location, 'Unknown' AS production_storage_location, 'Unknown' AS production_supervisor, 'Unknown' AS abc_indicator, 'Unknown' AS abc_indicator_desc, 'Unknown' AS availability_check_group, 'Unknown' AS alternative_bom, 'Unknown' AS bom_usage, CAST(NULL AS INT) AS planning_time_fence_days, CAST(NULL AS DECIMAL(13, 2)) AS basic_value, 'Unknown' AS plant_material_status, 'Unknown' AS plant_material_status_desc, CAST(NULL AS DATE) AS plant_status_valid_from, 'Unknown' AS is_batch_mgmt_reqd, 'Unknown' AS discontinuation_indicator, 'Unknown' AS is_discontinued, CAST(NULL AS DATE) AS discontinuation_date, 'Unknown' AS successor_material, 'Unknown' AS deletion_flag_plant, 'Unknown' AS is_deletion_flagged, 'Unknown' AS is_hazardous_material, 'Unknown' AS is_qm_procurement_active, 'Unknown' AS qi_stock_indicator, CAST(NULL AS DECIMAL(13,4)) AS standard_price, CAST(NULL AS DECIMAL(13,4)) AS moving_avg_price, CAST(NULL AS DECIMAL(5,0)) AS price_unit, 'Unknown' AS price_control, 'Unknown' AS valuation_class, CAST(NULL AS DECIMAL(13,4)) AS valuation_price, CAST(NULL AS DATE) AS material_last_changed_date, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current UNION ALL SELECT CAST(-2 AS BIGINT) AS material_plant_key, CAST(NULL AS BIGINT) AS material_key, '-2' AS material_plant_primary_key, '-2' AS material_number, '-2' AS plant_code, '-2' AS valuation_type, 'Not applicable' AS mrp_type, 'Not applicable' AS mrp_type_desc, 'Not applicable' AS mrp_controller, 'Not applicable' AS mrp_group_code, 'Not applicable' AS purchasing_group, CAST(NULL AS DECIMAL(3, 0)) AS planned_delivery_days, CAST(NULL AS DECIMAL(3, 0)) AS gr_processing_days, CAST(NULL AS DECIMAL(5, 1)) AS total_replenish_days, CAST(NULL AS DECIMAL(13, 3)) AS safety_stock_qty, CAST(NULL AS DECIMAL(13, 3)) AS reorder_point_qty, CAST(NULL AS DECIMAL(13, 3)) AS min_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS max_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS fixed_lot_size, 'Not applicable' AS special_procurement_type, 'Not applicable' AS procurement_type_code, 'Not applicable' AS origin_plant, 'Not applicable' AS default_storage_location, 'Not applicable' AS production_storage_location, 'Not applicable' AS production_supervisor, 'Not applicable' AS abc_indicator, 'Not applicable' AS abc_indicator_desc, 'Not applicable' AS availability_check_group, 'Not applicable' AS alternative_bom, 'Not applicable' AS bom_usage, CAST(NULL AS INT) AS planning_time_fence_days, CAST(NULL AS DECIMAL(13, 2)) AS basic_value, 'Not applicable' AS plant_material_status, 'Not applicable' AS plant_material_status_desc, CAST(NULL AS DATE) AS plant_status_valid_from, 'Not applicable' AS is_batch_mgmt_reqd, 'Not applicable' AS discontinuation_indicator, 'Not applicable' AS is_discontinued, CAST(NULL AS DATE) AS discontinuation_date, 'Not applicable' AS successor_material, 'Not applicable' AS deletion_flag_plant, 'Not applicable' AS is_deletion_flagged, 'Not applicable' AS is_hazardous_material, 'Not applicable' AS is_qm_procurement_active, 'Not applicable' AS qi_stock_indicator, CAST(NULL AS DECIMAL(13,4)) AS standard_price, CAST(NULL AS DECIMAL(13,4)) AS moving_avg_price, CAST(NULL AS DECIMAL(5,0)) AS price_unit, 'Not applicable' AS price_control, 'Not applicable' AS valuation_class, CAST(NULL AS DECIMAL(13,4)) AS valuation_price, CAST(NULL AS DATE) AS material_last_changed_date, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') t WHERE t.material_plant_key = u.material_plant_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant')) > 0, 'Silver source material_plant for dim_material_plant is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- SCD Type 2 MERGE. The source is the source query twice:
--   pass 1 (_close_pass = true)  every source row: used to CLOSE the current version when its hash changed, and to INSERT a brand-new key
--   pass 2 (_close_pass = false) only source rows whose hash differs from the current version: used to INSERT the new version (they can never match, so they always insert)
MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') AS tgt
USING (
  WITH staged AS (
/* source:begin */
SELECT material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current
FROM (
WITH stg AS (
-- dim_material_plant: One row per material + plant (+ valuation type where split valuation applies)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): material_key, mrp_type_desc, total_replenish_days, origin_plant, abc_indicator_desc, plant_material_status_desc, is_batch_mgmt_reqd, is_discontinued, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, valuation_price, material_last_changed_date
WITH base AS (
  SELECT
    b.material_number AS material_number,
    b.plant_code AS plant_code,
    s2.valuation_type AS valuation_type,
    b.mrp_type AS mrp_type,
    b.mrp_controller AS mrp_controller,
    b.mrp_group_code AS mrp_group_code,
    b.purchasing_group AS purchasing_group,
    b.planned_delivery_days AS planned_delivery_days,
    b.gr_processing_days AS gr_processing_days,
    b.safety_stock_qty AS safety_stock_qty,
    b.reorder_point_qty AS reorder_point_qty,
    b.min_lot_size AS min_lot_size,
    b.max_lot_size AS max_lot_size,
    b.fixed_lot_size AS fixed_lot_size,
    b.special_procurement_type AS special_procurement_type,
    b.procurement_type_code AS procurement_type_code,
    b.production_storage_location AS default_storage_location,
    b.default_storage_location AS production_storage_location,
    b.production_supervisor AS production_supervisor,
    b.abc_indicator AS abc_indicator,
    b.availability_check_group AS availability_check_group,
    b.alternative_bom AS alternative_bom,
    b.bom_usage AS bom_usage,
    b.planning_time_fence_days AS planning_time_fence_days,
    s1.basic_value AS basic_value,
    b.plant_material_status AS plant_material_status,
    b.plant_status_valid_from AS plant_status_valid_from,
    b.discontinuation_indicator AS discontinuation_indicator,
    b.discontinuation_date AS discontinuation_date,
    b.successor_material AS successor_material,
    b.deletion_flag_plant AS deletion_flag_plant,
    b.qi_stock_indicator AS qi_stock_indicator,
    s2.standard_price AS standard_price,
    s2.moving_average_price AS moving_avg_price,
    s2.price_unit AS price_unit,
    s2.vprsv AS price_control,
    s2.bklas AS valuation_class
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.forecast_parameters') t) x WHERE x._rn = 1) s1 ON b.client = s1.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY material_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_valuation') t) x WHERE x._rn = 1) s2 ON b.material_number = s2.material_number
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS material_key,
  CONCAT_WS(':', material_number, plant_code, valuation_type) AS material_plant_primary_key,
  NULL AS mrp_type_desc,
  NULL AS total_replenish_days,
  NULL AS origin_plant,
  NULL AS abc_indicator_desc,
  NULL AS plant_material_status_desc,
  NULL AS is_batch_mgmt_reqd,
  NULL AS is_discontinued,
  NULL AS is_deletion_flagged,
  NULL AS is_hazardous_material,
  NULL AS is_qm_procurement_active,
  NULL AS valuation_price,
  NULL AS material_last_changed_date
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.material_number, stg.plant_code, stg.valuation_type ORDER BY stg.material_number) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.material_key AS BIGINT) AS material_key,
    CAST(s.material_plant_primary_key AS STRING) AS material_plant_primary_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.valuation_type AS STRING) AS valuation_type,
    CAST(s.mrp_type AS STRING) AS mrp_type,
    CAST(s.mrp_type_desc AS STRING) AS mrp_type_desc,
    CAST(s.mrp_controller AS STRING) AS mrp_controller,
    CAST(s.mrp_group_code AS STRING) AS mrp_group_code,
    CAST(s.purchasing_group AS STRING) AS purchasing_group,
    CAST(s.planned_delivery_days AS DECIMAL(3, 0)) AS planned_delivery_days,
    CAST(s.gr_processing_days AS DECIMAL(3, 0)) AS gr_processing_days,
    CAST(s.total_replenish_days AS DECIMAL(5, 1)) AS total_replenish_days,
    CAST(s.safety_stock_qty AS DECIMAL(13, 3)) AS safety_stock_qty,
    CAST(s.reorder_point_qty AS DECIMAL(13, 3)) AS reorder_point_qty,
    CAST(s.min_lot_size AS DECIMAL(13, 3)) AS min_lot_size,
    CAST(s.max_lot_size AS DECIMAL(13, 3)) AS max_lot_size,
    CAST(s.fixed_lot_size AS DECIMAL(13, 3)) AS fixed_lot_size,
    CAST(s.special_procurement_type AS STRING) AS special_procurement_type,
    CAST(s.procurement_type_code AS STRING) AS procurement_type_code,
    CAST(s.origin_plant AS STRING) AS origin_plant,
    CAST(s.default_storage_location AS STRING) AS default_storage_location,
    CAST(s.production_storage_location AS STRING) AS production_storage_location,
    CAST(s.production_supervisor AS STRING) AS production_supervisor,
    CAST(s.abc_indicator AS STRING) AS abc_indicator,
    CAST(s.abc_indicator_desc AS STRING) AS abc_indicator_desc,
    CAST(s.availability_check_group AS STRING) AS availability_check_group,
    CAST(s.alternative_bom AS STRING) AS alternative_bom,
    CAST(s.bom_usage AS STRING) AS bom_usage,
    CAST(s.planning_time_fence_days AS INT) AS planning_time_fence_days,
    CAST(s.basic_value AS DECIMAL(13, 2)) AS basic_value,
    CAST(s.plant_material_status AS STRING) AS plant_material_status,
    CAST(s.plant_material_status_desc AS STRING) AS plant_material_status_desc,
    CAST(s.plant_status_valid_from AS DATE) AS plant_status_valid_from,
    CAST(s.is_batch_mgmt_reqd AS STRING) AS is_batch_mgmt_reqd,
    CAST(s.discontinuation_indicator AS STRING) AS discontinuation_indicator,
    CAST(s.is_discontinued AS STRING) AS is_discontinued,
    CAST(s.discontinuation_date AS DATE) AS discontinuation_date,
    CAST(s.successor_material AS STRING) AS successor_material,
    CAST(s.deletion_flag_plant AS STRING) AS deletion_flag_plant,
    CAST(s.is_deletion_flagged AS STRING) AS is_deletion_flagged,
    CAST(s.is_hazardous_material AS STRING) AS is_hazardous_material,
    CAST(s.is_qm_procurement_active AS STRING) AS is_qm_procurement_active,
    CAST(s.qi_stock_indicator AS STRING) AS qi_stock_indicator,
    CAST(s.standard_price AS DECIMAL(13,4)) AS standard_price,
    CAST(s.moving_avg_price AS DECIMAL(13,4)) AS moving_avg_price,
    CAST(s.price_unit AS DECIMAL(5,0)) AS price_unit,
    CAST(s.price_control AS STRING) AS price_control,
    CAST(s.valuation_class AS STRING) AS valuation_class,
    CAST(s.valuation_price AS DECIMAL(13,4)) AS valuation_price,
    CAST(s.material_last_changed_date AS DATE) AS material_last_changed_date
  FROM dedup s
)
,
hashed AS (
  SELECT final.*,
    sha2(concat_ws('||', COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(mrp_type AS STRING), '~'), COALESCE(CAST(mrp_type_desc AS STRING), '~'), COALESCE(CAST(mrp_controller AS STRING), '~'), COALESCE(CAST(mrp_group_code AS STRING), '~'), COALESCE(CAST(purchasing_group AS STRING), '~'), COALESCE(CAST(planned_delivery_days AS STRING), '~'), COALESCE(CAST(gr_processing_days AS STRING), '~'), COALESCE(CAST(total_replenish_days AS STRING), '~'), COALESCE(CAST(safety_stock_qty AS STRING), '~'), COALESCE(CAST(reorder_point_qty AS STRING), '~'), COALESCE(CAST(min_lot_size AS STRING), '~'), COALESCE(CAST(max_lot_size AS STRING), '~'), COALESCE(CAST(fixed_lot_size AS STRING), '~'), COALESCE(CAST(special_procurement_type AS STRING), '~'), COALESCE(CAST(procurement_type_code AS STRING), '~'), COALESCE(CAST(origin_plant AS STRING), '~'), COALESCE(CAST(default_storage_location AS STRING), '~'), COALESCE(CAST(production_storage_location AS STRING), '~'), COALESCE(CAST(production_supervisor AS STRING), '~'), COALESCE(CAST(abc_indicator AS STRING), '~'), COALESCE(CAST(abc_indicator_desc AS STRING), '~'), COALESCE(CAST(availability_check_group AS STRING), '~'), COALESCE(CAST(alternative_bom AS STRING), '~'), COALESCE(CAST(bom_usage AS STRING), '~'), COALESCE(CAST(planning_time_fence_days AS STRING), '~'), COALESCE(CAST(basic_value AS STRING), '~'), COALESCE(CAST(plant_material_status AS STRING), '~'), COALESCE(CAST(plant_material_status_desc AS STRING), '~'), COALESCE(CAST(plant_status_valid_from AS STRING), '~'), COALESCE(CAST(is_batch_mgmt_reqd AS STRING), '~'), COALESCE(CAST(discontinuation_indicator AS STRING), '~'), COALESCE(CAST(is_discontinued AS STRING), '~'), COALESCE(CAST(discontinuation_date AS STRING), '~'), COALESCE(CAST(successor_material AS STRING), '~'), COALESCE(CAST(deletion_flag_plant AS STRING), '~'), COALESCE(CAST(is_deletion_flagged AS STRING), '~'), COALESCE(CAST(is_hazardous_material AS STRING), '~'), COALESCE(CAST(is_qm_procurement_active AS STRING), '~'), COALESCE(CAST(qi_stock_indicator AS STRING), '~'), COALESCE(CAST(standard_price AS STRING), '~'), COALESCE(CAST(moving_avg_price AS STRING), '~'), COALESCE(CAST(price_unit AS STRING), '~'), COALESCE(CAST(price_control AS STRING), '~'), COALESCE(CAST(valuation_class AS STRING), '~'), COALESCE(CAST(valuation_price AS STRING), '~'), COALESCE(CAST(material_last_changed_date AS STRING), '~')), 256) AS row_hash
  FROM final
),
keyed AS (
  -- SCD Type 2 key rule: an unchanged row keeps its current surrogate key; a new or changed row gets MAX(key) + ROW_NUMBER() (a new key for every version)
  SELECT h.*,
    CAST(CASE WHEN e.material_plant_key IS NOT NULL AND e.row_hash = h.row_hash THEN e.material_plant_key
              ELSE (SELECT COALESCE(MAX(material_plant_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant')) + ROW_NUMBER() OVER (PARTITION BY (e.material_plant_key IS NOT NULL AND e.row_hash = h.row_hash) ORDER BY h.material_number, h.plant_code, h.valuation_type) END AS BIGINT) AS material_plant_key,
    CASE WHEN e.material_plant_key IS NULL THEN TIMESTAMP'1900-01-01 00:00:00' ELSE current_timestamp() END AS effective_from_timestamp
  FROM hashed h
  LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') e ON e.material_number <=> h.material_number AND e.plant_code <=> h.plant_code AND e.valuation_type <=> h.valuation_type AND e.is_current AND e.material_plant_key > 0
)
SELECT keyed.*,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp,
  current_timestamp() AS dw_update_timestamp,
  CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted,
  TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp,
  true AS is_current
FROM keyed
) x
/* source:end */
  )
  SELECT s.*, true AS _close_pass FROM staged s
  UNION ALL
  SELECT s.*, false AS _close_pass FROM staged s
  JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') c ON c.material_number <=> s.material_number AND c.plant_code <=> s.plant_code AND c.valuation_type <=> s.valuation_type AND c.src_client <=> s.src_client AND c.is_current AND c.material_plant_key > 0 AND c.row_hash <> s.row_hash
) AS src
ON tgt.material_number <=> src.material_number AND tgt.plant_code <=> src.plant_code AND tgt.valuation_type <=> src.valuation_type AND tgt.src_client <=> src.src_client AND tgt.is_current AND src._close_pass
-- MATCHED, hash different: the attributes changed -> close the current version (history kept)
WHEN MATCHED AND tgt.row_hash <> src.row_hash THEN UPDATE SET
    tgt.is_current = false,
    tgt.effective_to_timestamp = src.dw_update_timestamp,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id
-- MATCHED, hash same, row was soft-deleted: the key is back in the source -> reinstate it
WHEN MATCHED AND tgt.is_deleted AND tgt.row_hash = src.row_hash THEN UPDATE SET
    tgt.is_deleted = false,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id
-- MATCHED, hash same, not deleted: nothing changed -> no clause, the row is left untouched
-- NOT MATCHED (by target): a new key (first version) or the new version of a changed key -> insert
WHEN NOT MATCHED THEN INSERT (material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current)
  VALUES (src.material_plant_key, src.material_key, src.material_plant_primary_key, src.material_number, src.plant_code, src.valuation_type, src.mrp_type, src.mrp_type_desc, src.mrp_controller, src.mrp_group_code, src.purchasing_group, src.planned_delivery_days, src.gr_processing_days, src.total_replenish_days, src.safety_stock_qty, src.reorder_point_qty, src.min_lot_size, src.max_lot_size, src.fixed_lot_size, src.special_procurement_type, src.procurement_type_code, src.origin_plant, src.default_storage_location, src.production_storage_location, src.production_supervisor, src.abc_indicator, src.abc_indicator_desc, src.availability_check_group, src.alternative_bom, src.bom_usage, src.planning_time_fence_days, src.basic_value, src.plant_material_status, src.plant_material_status_desc, src.plant_status_valid_from, src.is_batch_mgmt_reqd, src.discontinuation_indicator, src.is_discontinued, src.discontinuation_date, src.successor_material, src.deletion_flag_plant, src.is_deletion_flagged, src.is_hazardous_material, src.is_qm_procurement_active, src.qi_stock_indicator, src.standard_price, src.moving_avg_price, src.price_unit, src.price_control, src.valuation_class, src.valuation_price, src.material_last_changed_date, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted, src.effective_from_timestamp, src.effective_to_timestamp, src.is_current)
-- NOT MATCHED BY SOURCE: the current row is no longer in Silver -> soft delete (history rows are never touched, unknown members -1/-2 are skipped)
WHEN NOT MATCHED BY SOURCE AND tgt.is_current AND NOT tgt.is_deleted AND tgt.material_plant_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_material_plant' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN material_plant_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
       SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS history_versions
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant')

-- COMMAND ----------

-- SCD Type 2 guard: every business key must have exactly ONE current version
SELECT assert_true((SELECT COUNT(*) FROM (SELECT material_number, plant_code, valuation_type FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE is_current AND material_plant_key > 0 GROUP BY material_number, plant_code, valuation_type HAVING COUNT(*) > 1)) = 0, 'dim_material_plant: more than one current version for a key') AS one_current_version_per_key
