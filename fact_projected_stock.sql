-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_projected_stock
-- MAGIC **Projected stock by material, plant and date (MRP view)**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_projected_stock`: Projected stock by material, plant and date (MRP view) |
-- MAGIC | Object type | Fact: Periodic snapshot (forward-looking MRP projection) |
-- MAGIC | Grain | One row per material + plant + projection date (MRP bucket) per MRP run date |
-- MAGIC | Surrogate key | snapshot key (ROW_NUMBER() on each load). Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | none: the snapshot is replaced as a whole. Natural grain: material + plant + projection date + MRP run date + src_client (MANDT) |
-- MAGIC | Readable primary key | material + plant + projection date + MRP run date + src_client (MANDT) |
-- MAGIC | Source tables (Silver) | `mrp_list_header` (MDKP): MRP list header: one row per material and plant with the MRP run date and MRP controller.<br>`mrp_list_element` (MDTB): MRP elements: availability date, element type (purchase order, sales order, planned order, reservation and so on), quantity and available quantity. Confirm names with your SAP team.<br>`fact_material_stock (opening stock)` (gold table): Current total own stock, used as the opening stock.<br>`dim_material, dim_material_plant (safety stock), dim_plant, dim_date` (gold table): Gold tables the fact looks its keys, safety stock and prices up in.<br>`fact_demand_forecast (average demand)` (gold table): Average daily forecast, used for the excess threshold. |
-- MAGIC | Dimension keys (foreign keys) | `material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`plant_key` to `dim_plant.plant_key` (on plant_code)<br>`material_key` to `dim_material.material_key` (on material_number) |
-- MAGIC | Role-playing date keys | `projection_date_key`, `mrp_run_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `(replace the whole table)`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 9 numeric measure columns (quantities and values) |
-- MAGIC | History | Periodic snapshot: each run replaces the picture. No SCD on the fact; the dimension version is chosen at load time (current version). |
-- MAGIC | CDC (change data capture) | Snapshot replace, no row-level CDC: each run rebuilds the whole picture from the latest Silver rows and replaces the table with INSERT OVERWRITE (a snapshot is a picture, not a history of rows). The Silver read is always the full current picture (an incremental window would shrink a replaced table), so `load_mode` does not limit the read. |
-- MAGIC | Data modelling concepts | Periodic snapshot fact; semi-additive measures (sum across materials, never across snapshot dates); snapshot date key (role-playing `dim_date`); surrogate key per run; dimension keys looked up at load time (-1 = Unknown, a late-arriving dimension row is fixed on the next run); flag columns (`is_*`) as factless indicators. |
-- MAGIC | KPIs fed | 31 Projected stock (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | safety_stock_qty, excess_threshold_qty, projection_period_count, src_logsys |
-- MAGIC | KPI calculation (from the columns of this table) | 31 Projected stock: projected_stock_qty and projected_stock_value (opening stock from the latest snapshot + running sum of planned receipts - planned requirements) [Ready (assumption)] |
-- MAGIC | Fact behaviour | One row per material, plant and projection date for each MRP run. Quantities are semi-additive: do not sum them across projection dates. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. reads Silver and the dimensions (key lookup, -1 when a key is not found: late-arriving dimension rows are fixed on the next run)
-- MAGIC 3. builds the rows from Silver inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. replaces the table with INSERT OVERWRITE (rule below)
-- MAGIC 6. shows the checks
-- MAGIC
-- MAGIC **Load rule (snapshot replace)**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | Every run | Silver has rows | `INSERT OVERWRITE`: the table is replaced with the current picture (a snapshot is a picture, not a history of rows) |
-- MAGIC | History | month-end or run-date copies | Keep a dated copy of the table if the history of the snapshot is needed (not done here) |
-- MAGIC | No MERGE | no matched / not-matched logic | Every row is new in each picture, so there is no key to match on |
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
-- MAGIC | `projected_stock_key` | BIGINT | Keys | gold | Hash of material, plant and projection date |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material_plant (gold lookup) | Derived in gold: material plant key. material_plant_key via material_number + plant_code |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Derived in gold: plant key. plant_key via plant_code |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Foreign key to dim_material. material_key via material_number; -1 if no match |
-- MAGIC | `projection_date_key` | INT | Keys | dim_date (gold lookup) | Date the projected stock is for. YYYYMMDD of the projection date (bucket start) |
-- MAGIC | `mrp_run_date_key` | INT | Keys | dim_date (gold lookup) | MRP run date; lets you compare a past projection with what happened. YYYYMMDD of the MRP run that produced the projection |
-- MAGIC | `material_number` | STRING | Codes and text | mrp_list_header / MDKP-MATNR | Material number. material_number |
-- MAGIC | `plant_code` | STRING | Codes and text | mrp_list_header / MDKP-PLWRK | Planning plant. plant_code |
-- MAGIC | `mrp_controller_code` | STRING | Codes and text | mrp_list_header / MDKP-DISPO | MRP controller responsible for the material. mrp_controller_code |
-- MAGIC | `projection_date` | DATE | Dates | mrp_list_element / MDTB-DAT00 | Date or bucket of the projection. availability date of the MRP element, grouped to the bucket |
-- MAGIC | `mrp_run_date` | DATE | Dates | mrp_list_header / MDKP-DSDAT (confirm) | When the projection was calculated. date of the MRP run |
-- MAGIC | `opening_stock_qty` | DECIMAL(13,3) | Measures and counts | fact_material_stock (gold lookup) / MARD | Total own stock of the latest snapshot in fact_material_stock |
-- MAGIC | `planned_receipt_qty` | DECIMAL(13,3) | Measures and counts | mrp_list_element / MDTB-MNG01 | Supply expected in the bucket. SUM(quantity) of receipt elements (PO, requisition, planned order, production order) in the bucket |
-- MAGIC | `planned_requirement_qty` | DECIMAL(13,3) | Measures and counts | mrp_list_element / MDTB-MNG01 | Demand expected in the bucket. SUM(quantity) of requirement elements (sales order, reservation, dependent and independent requirement) in the bucket, positive |
-- MAGIC | `net_movement_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | planned_receipt_qty - planned_requirement_qty |
-- MAGIC | `projected_stock_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold / MDTB-MNG03 (cross-check) | opening_stock_qty + running sum of net_movement_qty by projection_date |
-- MAGIC | `safety_stock_qty` | DECIMAL(13,3) | Measures and counts | dim_material_plant (gold lookup) / MARC-EISBE | Safety stock level. safety_stock_qty of the material and plant |
-- MAGIC | `excess_threshold_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | Level above which stock is excess. safety_stock_qty + excess_cover_days x average daily forecast_qty (fact_demand_forecast) |
-- MAGIC | `standard_price` | DECIMAL(13,4) | Measures and counts | dim_material_plant (gold lookup) / STPRS / PEINH | Standard price of the latest stock snapshot |
-- MAGIC | `projected_stock_value` | DECIMAL(15,2) | Measures and counts | calculated in gold | projected_stock_qty x standard_price |
-- MAGIC | `projection_period_count` | INT | Measures and counts | calculated in gold | Number of projection buckets. 1 per row; used to count buckets |
-- MAGIC | `is_projected_stockout` | BOOLEAN | Flags | calculated in gold | Stock is projected to run out. CASE WHEN projected_stock_qty < 0 THEN 1 ELSE 0 END |
-- MAGIC | `is_below_safety_stock` | BOOLEAN | Flags | calculated in gold | Projected stock is under the safety stock. CASE WHEN projected_stock_qty < safety_stock_qty THEN 1 ELSE 0 END |
-- MAGIC | `is_excess_stock` | BOOLEAN | Flags | calculated in gold | Projected stock is above the excess threshold. CASE WHEN projected_stock_qty > excess_threshold_qty THEN 1 ELSE 0 END |
-- MAGIC | `src_logsys` | STRING | Audit | gold | Derived in gold: src logsys. Audit / source system value set at load |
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

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.mrp_list_header')) > 0, 'Silver source mrp_list_header for fact_projected_stock is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock') (projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted FROM (
/* source:begin */
SELECT projected_stock_key, material_plant_key, plant_key, material_key, projection_date_key, mrp_run_date_key, material_number, plant_code, mrp_controller_code, projection_date, mrp_run_date, opening_stock_qty, planned_receipt_qty, planned_requirement_qty, net_movement_qty, projected_stock_qty, safety_stock_qty, excess_threshold_qty, standard_price, projected_stock_value, projection_period_count, is_projected_stockout, is_below_safety_stock, is_excess_stock, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg0 AS (
-- fact_projected_stock: One row per material + plant + projection date (MRP bucket) per MRP run date
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): safety_stock_qty, excess_threshold_qty, projection_period_count, src_logsys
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
  WHERE COALESCE(b.is_deleted,false) = false
)
SELECT base.*,
  NULL AS safety_stock_qty,
  NULL AS excess_threshold_qty,
  NULL AS projection_period_count,
  NULL AS src_logsys
FROM base
),
op AS (
  SELECT material_number AS _op_mat, plant_code AS _op_plant, SUM(total_own_stock_qty) AS _op_qty, MAX(standard_price) AS _op_price
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')
  WHERE COALESCE(is_deleted, false) = false AND snapshot_date_key = (SELECT MAX(snapshot_date_key) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock'))
  GROUP BY material_number, plant_code
),
k1 AS (
  SELECT stg0.*, CAST(xxhash64(stg0.material_number, stg0.plant_code, CAST(stg0.projection_date AS STRING)) AS BIGINT) AS projected_stock_key,
         COALESCE(CAST(date_format(stg0.projection_date, 'yyyyMMdd') AS INT), 0) AS projection_date_key,
         COALESCE(CAST(date_format(stg0.mrp_run_date, 'yyyyMMdd') AS INT), 0) AS mrp_run_date_key,
         COALESCE(stg0.planned_receipt_qty, 0) - COALESCE(stg0.planned_requirement_qty, 0) AS net_movement_qty,
         COALESCE(op._op_qty, 0) AS opening_stock_qty, op._op_price AS standard_price
  FROM stg0 LEFT JOIN op ON op._op_mat = stg0.material_number AND op._op_plant = stg0.plant_code
),
k2 AS (
  SELECT k1.*, k1.opening_stock_qty + SUM(k1.net_movement_qty) OVER (PARTITION BY k1.material_number, k1.plant_code ORDER BY k1.projection_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS projected_stock_qty
  FROM k1
),
stg AS (
  SELECT k2.*, k2.projected_stock_qty * k2.standard_price AS projected_stock_value,
         CASE WHEN k2.projected_stock_qty < 0 THEN 1 ELSE 0 END AS is_projected_stockout,
         CASE WHEN k2.projected_stock_qty < k2.safety_stock_qty THEN 1 ELSE 0 END AS is_below_safety_stock,
         CASE WHEN k2.projected_stock_qty > k2.excess_threshold_qty THEN 1 ELSE 0 END AS is_excess_stock
  FROM k2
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
  
LEFT JOIN (SELECT material_plant_key AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted) f1 ON s.material_number <=> f1._d_material_number AND s.plant_code <=> f1._d_plant_code AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) >= f1._eff_from AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) < f1._eff_to  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f2 ON s.plant_code <=> f2._d_plant_code  LEFT JOIN (SELECT material_key AS _fk, material_number AS _d_material_number, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted) f3 ON s.material_number <=> f3._d_material_number AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) >= f3._eff_from AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) < f3._eff_to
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
/* source:end */
) src

-- COMMAND ----------

SELECT 'fact_projected_stock' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_projected_stock')
