-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_material_stock
-- MAGIC **Current stock by material, plant and storage location**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_material_stock`: Current stock by material, plant and storage location |
-- MAGIC | Object type | Fact: Periodic snapshot |
-- MAGIC | Grain | One row per material + plant + storage location per snapshot date |
-- MAGIC | Surrogate key | snapshot key (ROW_NUMBER() on each load). Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | none: the snapshot is replaced as a whole. Natural grain: material + plant + storage location (natural key) + src_client (MANDT) |
-- MAGIC | Readable primary key | material + plant + storage location (natural key) + src_client (MANDT) |
-- MAGIC | Source tables (Silver) | `material_storage_location` (MARD): Only source: stock quantities per storage location<br>`material_reservation` (RESB): Open reservations: required and withdrawn quantity, used for open demand<br>`dim_material_plant (standard price, from MBEW)` (gold table): Gold table the fact also reads<br>`fact_material_movement (last movement date)` (gold table): Gold table the fact also reads |
-- MAGIC | Dimension keys (foreign keys) | `material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`plant_key` to `dim_plant.plant_key` (on plant_code)<br>`material_key` to `dim_material.material_key` (on material_number) |
-- MAGIC | Role-playing date keys | `snapshot_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `(replace the whole table)`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 10 numeric measure columns (quantities and values) |
-- MAGIC | History | Periodic snapshot: each run replaces the picture. No SCD on the fact; the dimension version is chosen at load time (current version). |
-- MAGIC | CDC (change data capture) | Snapshot replace, no row-level CDC: each run rebuilds the whole picture from the latest Silver rows and replaces the table with INSERT OVERWRITE (a snapshot is a picture, not a history of rows). The Silver read is always the full current picture (an incremental window would shrink a replaced table), so `load_mode` does not limit the read. |
-- MAGIC | Data modelling concepts | Periodic snapshot fact; semi-additive measures (sum across materials, never across snapshot dates); snapshot date key (role-playing `dim_date`); surrogate key per run; dimension keys looked up at load time (-1 = Unknown, a late-arriving dimension row is fixed on the next run); flag columns (`is_*`) as factless indicators. |
-- MAGIC | KPIs fed | 17 Inventory turnover (supporting)<br>18 Days inventory outstanding (primary)<br>19 Stockout rate (primary)<br>20 Slow-moving and obsolete stock (primary)<br>27 Cash conversion cycle (primary)<br>31 Projected stock (supporting) |
-- MAGIC | Columns still NULL (rule to confirm) | src_logsys |
-- MAGIC | KPI calculation (from the columns of this table) | 18 Days inventory outstanding: AVG(stock_value) x days in the month / SUM(consumption_value of fact_material_movement) [Ready]<br>19 Stockout rate: SUM(is_stockout) / COUNT(*), rows with open_demand_qty > 0; snapshot month [Ready]<br>20 Slow-moving and obsolete stock: SUM(stock_value WHERE is_slow_moving = 1) / SUM(stock_value); snapshot month [Ready]<br>27 Cash conversion cycle: days inventory outstanding (KPI 18) minus days payable outstanding (KPI 25); receivables are not in the model [Ready (assumption)] |
-- MAGIC | Fact behaviour | One row per material, plant and storage location for each snapshot date. Stock quantities are semi-additive: sum across materials, never across snapshot dates. |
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
-- MAGIC | `stock_snapshot_key` | BIGINT | Keys | gold | Derived in gold: stock snapshot key. ROW_NUMBER() surrogate |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material (gold lookup) | Derived in gold: material plant key. material_plant_key via material_number + plant_code |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Derived in gold: plant key. plant_key via plant_code |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Foreign key to dim_material. material_key via material_number; -1 if no match |
-- MAGIC | `snapshot_date_key` | INT | Keys | dim_date (gold lookup) | Snapshot date; month-end rows are kept for history. YYYYMMDD of the snapshot date |
-- MAGIC | `material_number` | STRING | Codes and text | material_storage_location / MATNR | Material number. material_number |
-- MAGIC | `plant_code` | STRING | Codes and text | material_storage_location / WERKS | Plant. plant_code |
-- MAGIC | `storage_location_code` | STRING | Codes and text | material_storage_location / LGORT | Storage location. storage_location_code |
-- MAGIC | `maintenance_status` | STRING | Codes and text | material_storage_location / PSTAT | Maintenance status. maintenance_status |
-- MAGIC | `is_deletion_flagged` | STRING | Flags | calculated in gold | Deletion flag. Calculated: is_deletion_flagged |
-- MAGIC | `unrestricted_stock_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / LABST | Unrestricted-use stock. unrestricted quantity (SAP LABST) |
-- MAGIC | `quality_inspection_stock_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / INSME | Stock in quality inspection. quality_inspection quantity (SAP INSME) |
-- MAGIC | `blocked_stock_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / SPEME | Blocked stock. blocked quantity (SAP SPEME) |
-- MAGIC | `transfer_stock_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / UMLME | Stock in transfer. transfer quantity (SAP UMLME) |
-- MAGIC | `restricted_stock_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / EINME | Restricted-use stock. restricted quantity (SAP EINME) |
-- MAGIC | `blocked_stock_returns_qty` | DECIMAL(13,3) | Measures and counts | material_storage_location / RETME | Blocked stock returns. blocked_stock_returns quantity (SAP RETME) |
-- MAGIC | `total_own_stock_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | Derived in gold: total own stock qty. Sum of the six stock quantities |
-- MAGIC | `src_logsys` | STRING | Audit | gold | Derived in gold: src logsys. Audit / source system value set at load |
-- MAGIC | `standard_price` | DECIMAL(13,4) | Measures and counts | dim_material_plant (gold lookup) / STPRS / PEINH | Unit valuation price of the material in the plant. standard_price / price_unit via material_plant_key |
-- MAGIC | `stock_value` | DECIMAL(15,2) | Measures and counts | calculated in gold | Value of the stock on hand. total_own_stock_qty * standard_price |
-- MAGIC | `open_demand_qty` | DECIMAL(13,3) | Measures and counts | material_reservation / RESB-BDMNG - ENMNG | Open requirements for the material, plant and location. SUM(required_qty - withdrawn_qty) of open reservations |
-- MAGIC | `last_movement_date` | DATE | Dates | fact_material_movement (gold) / BUDAT | Date of the last usage movement. MAX(posting_date) of consumption and issue movements |
-- MAGIC | `days_since_last_movement` | INT | Measures and counts | calculated in gold | Days the stock has not moved. DATEDIFF(DAY, last_movement_date, @today) |
-- MAGIC | `is_stockout` | BOOLEAN | Flags | calculated in gold | There is demand but no usable stock. CASE WHEN open_demand_qty > 0 AND unrestricted_stock_qty <= 0 THEN 1 ELSE 0 END |
-- MAGIC | `is_slow_moving` | BOOLEAN | Flags | calculated in gold | Stock has not moved for a set period. CASE WHEN total_own_stock_qty > 0 AND days_since_last_movement > 180 THEN 1 ELSE 0 END (180 days is a parameter: confirm) |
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
CREATE WIDGET TEXT slow_moving_days DEFAULT '180';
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

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_storage_location')) > 0, 'Silver source material_storage_location for fact_material_stock is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock') (stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted)
SELECT stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted FROM (
/* source:begin */
SELECT stock_snapshot_key, material_plant_key, plant_key, material_key, snapshot_date_key, material_number, plant_code, storage_location_code, maintenance_status, is_deletion_flagged, unrestricted_stock_qty, quality_inspection_stock_qty, blocked_stock_qty, transfer_stock_qty, restricted_stock_qty, blocked_stock_returns_qty, total_own_stock_qty, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, standard_price, stock_value, open_demand_qty, last_movement_date, days_since_last_movement, is_stockout, is_slow_moving, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_material_stock: One row per material + plant + storage location per snapshot date
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- Still NULL: src_logsys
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
    COALESCE(s1.open_demand_qty, 0) AS open_demand_qty,
    CAST(b.is_deletion_flagged AS STRING) AS is_deletion_flagged_src,
    mp.standard_price / COALESCE(NULLIF(mp.price_unit, 0), 1) AS unit_price,
    lm.last_movement_date AS last_movement_date
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_storage_location') b
  -- Open demand = open reservation quantity (required less withdrawn) of reservations that are not deleted and not finally issued
  LEFT JOIN (SELECT CASE WHEN TRY_CAST(r.material_number AS DECIMAL(38,0)) IS NOT NULL THEN CAST(TRY_CAST(r.material_number AS DECIMAL(38,0)) AS STRING) ELSE TRIM(r.material_number) END AS material_number, r.plant_code, r.storage_location_code, SUM(GREATEST(COALESCE(r.bdmng,0) - COALESCE(r.enmng,0), 0)) AS open_demand_qty
             FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_reservation') r
             WHERE COALESCE(r.is_deleted,false) = false AND COALESCE(r.xloek,'') <> 'X' AND COALESCE(r.kzear,'') <> 'X'
             GROUP BY 1,2,3) s1 ON s1.material_number <=> b.material_number AND s1.plant_code <=> b.plant_code AND s1.storage_location_code <=> b.storage_location_code
  -- Standard price per unit from the current material-plant version (Gold dimension)
  LEFT JOIN (SELECT material_number, plant_code, standard_price, price_unit FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE is_current AND NOT is_deleted AND material_plant_key > 0) mp ON mp.material_number <=> b.material_number AND mp.plant_code <=> b.plant_code
  -- Last consumption or issue movement of the material and plant (Gold fact_material_movement, loaded in the wave before this fact)
  LEFT JOIN (SELECT material_number, plant_code, MAX(posting_date) AS last_movement_date FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_movement') WHERE NOT is_deleted AND (is_consumption OR is_goods_issue) GROUP BY 1,2) lm ON lm.material_number <=> b.material_number AND lm.plant_code <=> b.plant_code
  WHERE COALESCE(b.is_deleted,false) = false
)
SELECT base.*,
  CAST(ROW_NUMBER() OVER (ORDER BY material_number, plant_code, storage_location_code) AS BIGINT) AS stock_snapshot_key,
  CAST(date_format(current_date(), 'yyyyMMdd') AS INT) AS snapshot_date_key,
  is_deletion_flagged_src AS is_deletion_flagged,
  COALESCE(unrestricted_stock_qty,0) + COALESCE(quality_inspection_stock_qty,0) + COALESCE(blocked_stock_qty,0) + COALESCE(restricted_stock_qty,0) AS total_own_stock_qty,
  NULL AS src_logsys,
  unit_price AS standard_price,
  CAST((COALESCE(unrestricted_stock_qty,0) + COALESCE(quality_inspection_stock_qty,0) + COALESCE(blocked_stock_qty,0) + COALESCE(restricted_stock_qty,0)) * COALESCE(unit_price,0) AS DECIMAL(15,2)) AS stock_value,
  datediff(current_date(), last_movement_date) AS days_since_last_movement,
  CASE WHEN open_demand_qty > 0 AND unrestricted_stock_qty <= 0 THEN 1 ELSE 0 END AS is_stockout,
  -- Slow moving: stock on hand and no consumption or issue for more than :slow_moving_days days (a parameter, default 180)
  CASE WHEN COALESCE(unrestricted_stock_qty,0) + COALESCE(quality_inspection_stock_qty,0) + COALESCE(blocked_stock_qty,0) + COALESCE(restricted_stock_qty,0) > 0
            AND (last_movement_date IS NULL OR datediff(current_date(), last_movement_date) > CAST(:slow_moving_days AS INT)) THEN 1 ELSE 0 END AS is_slow_moving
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

SELECT 'fact_material_stock' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_material_stock')
