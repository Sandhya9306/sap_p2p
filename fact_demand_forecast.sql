-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_demand_forecast
-- MAGIC **Forecast versus actual demand by material, plant and period**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_demand_forecast`: Forecast versus actual demand by material, plant and period |
-- MAGIC | Object type | Fact: Periodic snapshot (forecast per period) |
-- MAGIC | Grain | One row per material + plant + forecast model + forecast period |
-- MAGIC | Surrogate key | snapshot key (ROW_NUMBER() on each load). Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | none: the snapshot is replaced as a whole. Natural grain: material + plant + forecast model + forecast period start date + src_client (MANDT) |
-- MAGIC | Readable primary key | material + plant + forecast model + forecast period start date + src_client (MANDT) |
-- MAGIC | Source tables (Silver) | `material_forecast` (MAPR + PROP + PROW): Forecast master (material + plant), forecast parameters and forecast values per period. MAPR links a material and plant to its forecast: MAPR.PNUM1 = PROP.PNUM1 gives the parameters; PROP.PNUM2 = PROW.PNUM2 gives the values. PROP holds the forecast model (PRMOD), profile (PROPR), smoothing factors (ALPHA, BETA, GAMMA, DELTA), tracking limit (SIGGR) and period counts (PERAN, ANZPR, PERIN, PERIO). PROW holds the corrected forecast (KOWRT), system forecast (PRWRT) and consumption (VERBR). Confirm names with your SAP team.<br>`material_plant (MARC)` (MARC): Forecast model (PRMOD) and period indicator (PERKZ) of each material and plant.<br>`fact_material_movement (consumption check)` (gold table): Goods issues for consumption, used to reconcile actual_qty to real consumption.<br>`dim_material, dim_material_plant, dim_plant, dim_forecast_model, dim_date` (gold table): Gold tables the fact looks its keys up in. |
-- MAGIC | Dimension keys (foreign keys) | `material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`plant_key` to `dim_plant.plant_key` (on plant_code)<br>`material_key` to `dim_material.material_key` (on material_number)<br>`forecast_model_key` to `dim_forecast_model.forecast_model_key` (on forecast_model_code) |
-- MAGIC | Role-playing date keys | `forecast_period_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `(replace the whole table)`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 10 numeric measure columns (quantities and values) |
-- MAGIC | History | Periodic snapshot: each run replaces the picture. No SCD on the fact; the dimension version is chosen at load time (current version). |
-- MAGIC | CDC (change data capture) | Snapshot replace, no row-level CDC: each run rebuilds the whole picture from the latest Silver rows and replaces the table with INSERT OVERWRITE (a snapshot is a picture, not a history of rows). The Silver read is always the full current picture (an incremental window would shrink a replaced table), so `load_mode` does not limit the read. |
-- MAGIC | Data modelling concepts | Periodic snapshot fact; semi-additive measures (sum across materials, never across snapshot dates); snapshot date key (role-playing `dim_date`); surrogate key per run; dimension keys looked up at load time (-1 = Unknown, a late-arriving dimension row is fixed on the next run); flag columns (`is_*`) as factless indicators. |
-- MAGIC | KPIs fed | 30 Forecast accuracy (WAPE-based) (primary)<br>31 Projected stock (supporting)<br>32 Forecast bias (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | demand_forecast_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, forecast_period_count, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_logsys |
-- MAGIC | KPI calculation (from the columns of this table) | 30 Forecast accuracy (WAPE-based): 1 - SUM(abs_error_qty) / SUM(actual_qty): forecast and actual quantity columns are NULL until the MRP forecast source is mapped [Needs source rule]<br>32 Forecast bias: SUM(signed_error_qty) / SUM(actual_qty): columns are NULL until the MRP forecast source is mapped [Needs source rule] |
-- MAGIC | Fact behaviour | One row per material, plant, forecast model and period. Forecast quantities are additive across materials, not across overlapping runs. |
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
-- MAGIC | `demand_forecast_key` | BIGINT | Keys | gold | Derived in gold: demand forecast key. ROW_NUMBER() surrogate |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material_plant (gold lookup) | Derived in gold: material plant key. material_plant_key via material_number + plant_code |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Derived in gold: plant key. plant_key via plant_code |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Foreign key to dim_material. material_key via material_number; -1 if no match |
-- MAGIC | `forecast_model_key` | BIGINT | Keys | dim_forecast_model (gold lookup) | Foreign key to dim_forecast_model. forecast_model_key via forecast_model_code; -1 if no match, -2 if no model is set |
-- MAGIC | `forecast_period_date_key` | INT | Keys | dim_date (gold lookup) | Period the forecast and actual belong to. YYYYMMDD of the first day of the forecast period |
-- MAGIC | `material_number` | STRING | Codes and text | material_forecast / MATNR | Material number. material_number |
-- MAGIC | `plant_code` | STRING | Codes and text | material_forecast / WERKS | Plant. plant_code |
-- MAGIC | `forecast_model_code` | STRING | Codes and text | material_forecast (PROP); material_plant (MARC) if no PROP row / PROP-PRMOD; MARC-PRMOD as fallback | Forecast model used (PROP keeps the model of the run; confirm how many versions PROP keeps). forecast model used for the forecast run |
-- MAGIC | `period_indicator` | STRING | Codes and text | material_plant (MARC) / MARC-PERKZ | Bucket: day, week, month or posting period. period indicator of the forecast |
-- MAGIC | `forecast_period_start_date` | DATE | Dates | material_forecast / PROW period (confirm) | Start of the period. first day of the forecast period |
-- MAGIC | `forecast_period_end_date` | DATE | Dates | material_forecast / PROW period (confirm) | End of the period. last day of the forecast period |
-- MAGIC | `forecast_run_date` | DATE | Dates | material_forecast / MAPR (confirm) | Used to judge the forecast at a fixed lag. date of the forecast run that produced the value |
-- MAGIC | `forecast_qty` | DECIMAL(13,3) | Measures and counts | material_forecast / PROW-KOWRT | Forecast demand used by the KPIs. corrected forecast value (planner-adjusted); PRWRT when no correction |
-- MAGIC | `system_forecast_qty` | DECIMAL(13,3) | Measures and counts | material_forecast / PROW-PRWRT | System forecast, kept to compare with the corrected one. forecast value calculated by SAP before any correction |
-- MAGIC | `actual_qty` | DECIMAL(13,3) | Measures and counts | material_forecast / PROW-VERBR | Actual demand. consumption for the period (cross-check with goods issues in fact_material_movement) |
-- MAGIC | `signed_error_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | Forecast error with sign: positive = over-forecast. forecast_qty - actual_qty |
-- MAGIC | `abs_error_qty` | DECIMAL(13,3) | Measures and counts | calculated in gold | Absolute forecast error. ABS(forecast_qty - actual_qty) |
-- MAGIC | `forecast_period_count` | INT | Measures and counts | calculated in gold | Number of forecast periods. 1 per row; used to count periods |
-- MAGIC | `is_over_forecast` | BOOLEAN | Flags | calculated in gold | Forecast was above actual. CASE WHEN signed_error_qty > 0 THEN 1 ELSE 0 END |
-- MAGIC | `is_under_forecast` | BOOLEAN | Flags | calculated in gold | Forecast was below actual. CASE WHEN signed_error_qty < 0 THEN 1 ELSE 0 END |
-- MAGIC | `has_actual_demand` | BOOLEAN | Flags | calculated in gold | Period has a forecast or demand; empty periods are excluded from the KPIs. CASE WHEN actual_qty > 0 OR forecast_qty > 0 THEN 1 ELSE 0 END |
-- MAGIC | `forecast_profile_code` | STRING | Forecast parameters | material_forecast / PROP-PROPR | Forecast profile used for the forecast run. forecast_profile_code |
-- MAGIC | `forecast_version` | INT | Forecast parameters | material_forecast / PROP-VERSP | Version number of the forecast parameters (confirm with HSNUM). forecast_version |
-- MAGIC | `model_selection_code` | STRING | Forecast parameters | material_forecast / PROP-MODAW | How the model was chosen: fixed, or tested for trend or seasonal pattern. model_selection_code |
-- MAGIC | `alpha_factor` | DECIMAL(3,2) | Forecast parameters | material_forecast / PROP-ALPHA | Smoothing factor for the basic value. alpha_factor |
-- MAGIC | `beta_factor` | DECIMAL(3,2) | Forecast parameters | material_forecast / PROP-BETA | Smoothing factor for the trend value. beta_factor |
-- MAGIC | `gamma_factor` | DECIMAL(3,2) | Forecast parameters | material_forecast / PROP-GAMMA | Smoothing factor for the seasonal index. gamma_factor |
-- MAGIC | `delta_factor` | DECIMAL(3,2) | Forecast parameters | material_forecast / PROP-DELTA | Smoothing factor for the mean absolute deviation (MAD). delta_factor |
-- MAGIC | `tracking_limit` | DECIMAL(5,3) | Forecast parameters | material_forecast / PROP-SIGGR | Tracking limit: the forecast is flagged when the error passes it. tracking_limit |
-- MAGIC | `history_periods_used` | STRING |  |  |  |
-- MAGIC | `forecast_horizon_periods` | STRING |  |  |  |
-- MAGIC | `initialization_periods` | STRING |  |  |  |
-- MAGIC | `periods_per_season` | STRING |  |  |  |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast') (
  demand_forecast_key BIGINT,
  material_plant_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  forecast_model_key BIGINT,
  forecast_period_date_key INT,
  material_number STRING,
  plant_code STRING,
  forecast_model_code STRING,
  period_indicator STRING,
  forecast_period_start_date DATE,
  forecast_period_end_date DATE,
  forecast_run_date DATE,
  forecast_qty DECIMAL(13,3),
  system_forecast_qty DECIMAL(13,3),
  actual_qty DECIMAL(13,3),
  signed_error_qty DECIMAL(13,3),
  abs_error_qty DECIMAL(13,3),
  forecast_period_count INT,
  is_over_forecast BOOLEAN,
  is_under_forecast BOOLEAN,
  has_actual_demand BOOLEAN,
  forecast_profile_code STRING,
  forecast_version INT,
  model_selection_code STRING,
  alpha_factor DECIMAL(3,2),
  beta_factor DECIMAL(3,2),
  gamma_factor DECIMAL(3,2),
  delta_factor DECIMAL(3,2),
  tracking_limit DECIMAL(5,3),
  history_periods_used STRING,
  forecast_horizon_periods STRING,
  initialization_periods STRING,
  periods_per_season STRING,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant')) > 0, 'Silver source material_plant for fact_demand_forecast is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast') (demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted FROM (
/* source:begin */
SELECT demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_demand_forecast: One row per material + plant + forecast model + forecast period
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): demand_forecast_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, forecast_period_count, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_logsys
WITH base AS (
  SELECT
    1 AS _dummy
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant') b
  WHERE COALESCE(b.is_deleted,false) = false
)
SELECT base.*,
  NULL AS demand_forecast_key,
  NULL AS forecast_period_date_key,
  NULL AS material_number,
  NULL AS plant_code,
  NULL AS forecast_model_code,
  NULL AS period_indicator,
  NULL AS forecast_period_start_date,
  NULL AS forecast_period_end_date,
  NULL AS forecast_run_date,
  NULL AS forecast_qty,
  NULL AS system_forecast_qty,
  NULL AS actual_qty,
  NULL AS signed_error_qty,
  ABS(forecast_qty - actual_qty) AS abs_error_qty,
  NULL AS forecast_period_count,
  CASE WHEN signed_error_qty > 0 THEN 1 ELSE 0 END AS is_over_forecast,
  CASE WHEN signed_error_qty < 0 THEN 1 ELSE 0 END AS is_under_forecast,
  CASE WHEN actual_qty > 0 OR forecast_qty > 0 THEN 1 ELSE 0 END AS has_actual_demand,
  NULL AS forecast_profile_code,
  NULL AS forecast_version,
  NULL AS model_selection_code,
  NULL AS alpha_factor,
  NULL AS beta_factor,
  NULL AS gamma_factor,
  NULL AS delta_factor,
  NULL AS tracking_limit,
  NULL AS history_periods_used,
  NULL AS forecast_horizon_periods,
  NULL AS initialization_periods,
  NULL AS periods_per_season,
  NULL AS src_logsys
FROM base
),
dedup AS (
  SELECT * FROM stg
),
final AS (
  SELECT
    CAST(s.demand_forecast_key AS BIGINT) AS demand_forecast_key,
    CAST(COALESCE(f1._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(COALESCE(f2._fk, -1) AS BIGINT) AS plant_key,
    CAST(COALESCE(f3._fk, -1) AS BIGINT) AS material_key,
    CAST(COALESCE(f4._fk, -1) AS BIGINT) AS forecast_model_key,
    CAST(s.forecast_period_date_key AS INT) AS forecast_period_date_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.forecast_model_code AS STRING) AS forecast_model_code,
    CAST(s.period_indicator AS STRING) AS period_indicator,
    CAST(s.forecast_period_start_date AS DATE) AS forecast_period_start_date,
    CAST(s.forecast_period_end_date AS DATE) AS forecast_period_end_date,
    CAST(s.forecast_run_date AS DATE) AS forecast_run_date,
    CAST(s.forecast_qty AS DECIMAL(13,3)) AS forecast_qty,
    CAST(s.system_forecast_qty AS DECIMAL(13,3)) AS system_forecast_qty,
    CAST(s.actual_qty AS DECIMAL(13,3)) AS actual_qty,
    CAST(s.signed_error_qty AS DECIMAL(13,3)) AS signed_error_qty,
    CAST(s.abs_error_qty AS DECIMAL(13,3)) AS abs_error_qty,
    CAST(s.forecast_period_count AS INT) AS forecast_period_count,
    CAST(s.is_over_forecast AS BOOLEAN) AS is_over_forecast,
    CAST(s.is_under_forecast AS BOOLEAN) AS is_under_forecast,
    CAST(s.has_actual_demand AS BOOLEAN) AS has_actual_demand,
    CAST(s.forecast_profile_code AS STRING) AS forecast_profile_code,
    CAST(s.forecast_version AS INT) AS forecast_version,
    CAST(s.model_selection_code AS STRING) AS model_selection_code,
    CAST(s.alpha_factor AS DECIMAL(3,2)) AS alpha_factor,
    CAST(s.beta_factor AS DECIMAL(3,2)) AS beta_factor,
    CAST(s.gamma_factor AS DECIMAL(3,2)) AS gamma_factor,
    CAST(s.delta_factor AS DECIMAL(3,2)) AS delta_factor,
    CAST(s.tracking_limit AS DECIMAL(5,3)) AS tracking_limit,
    CAST(s.history_periods_used AS STRING) AS history_periods_used,
    CAST(s.forecast_horizon_periods AS STRING) AS forecast_horizon_periods,
    CAST(s.initialization_periods AS STRING) AS initialization_periods,
    CAST(s.periods_per_season AS STRING) AS periods_per_season,
    CAST(s.src_logsys AS STRING) AS src_logsys
  FROM dedup s
  
LEFT JOIN (SELECT material_plant_key AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted) f1 ON s.material_number <=> f1._d_material_number AND s.plant_code <=> f1._d_plant_code AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) >= f1._eff_from AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) < f1._eff_to  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f2 ON s.plant_code <=> f2._d_plant_code  LEFT JOIN (SELECT material_key AS _fk, material_number AS _d_material_number, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted) f3 ON s.material_number <=> f3._d_material_number AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) >= f3._eff_from AND COALESCE(CAST(NULL AS DATE), CURRENT_DATE()) < f3._eff_to  LEFT JOIN (SELECT MIN(forecast_model_key) AS _fk, forecast_model_code AS _d_forecast_model_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') WHERE NOT is_deleted GROUP BY forecast_model_code) f4 ON s.forecast_model_code <=> f4._d_forecast_model_code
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

SELECT 'fact_demand_forecast' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN forecast_model_key = -1 THEN 1 ELSE 0 END) AS forecast_model_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast')
