-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_demand_forecast
-- MAGIC **Forecast versus actual demand by material, plant and period**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per material + plant + forecast model + forecast period |
-- MAGIC | Match key | none (snapshot table) + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 0 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_forecast, material_plant (MARC), fact_material_movement (consumption check), dim_material, dim_material_plant, dim_plant, dim_forecast_model, dim_date |
-- MAGIC | Columns still NULL (rule to confirm) | demand_forecast_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, forecast_period_count, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods ... |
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

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_demand_forecast') (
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

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_demand_forecast')
SELECT demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_demand_forecast: One row per material + plant + forecast model + forecast period
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): demand_forecast_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, forecast_period_count, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_logsys
WITH base AS (
  SELECT
    1 AS _dummy
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_plant') b
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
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
  
LEFT JOIN (SELECT MIN(material_plant_key) AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted GROUP BY material_number, plant_code) f1 ON s.material_number <=> f1._d_material_number AND s.plant_code <=> f1._d_plant_code  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f2 ON s.plant_code <=> f2._d_plant_code  LEFT JOIN (SELECT MIN(material_key) AS _fk, material_number AS _d_material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted GROUP BY material_number) f3 ON s.material_number <=> f3._d_material_number  LEFT JOIN (SELECT MIN(forecast_model_key) AS _fk, forecast_model_code AS _d_forecast_model_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_forecast_model') WHERE NOT is_deleted GROUP BY forecast_model_code) f4 ON s.forecast_model_code <=> f4._d_forecast_model_code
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_demand_forecast')) > 0, 'Source for fact_demand_forecast is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- Snapshot fact: the table is replaced with the current picture on every run (full or incremental)
INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast') (demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT demand_forecast_key, material_plant_key, plant_key, material_key, forecast_model_key, forecast_period_date_key, material_number, plant_code, forecast_model_code, period_indicator, forecast_period_start_date, forecast_period_end_date, forecast_run_date, forecast_qty, system_forecast_qty, actual_qty, signed_error_qty, abs_error_qty, forecast_period_count, is_over_forecast, is_under_forecast, has_actual_demand, forecast_profile_code, forecast_version, model_selection_code, alpha_factor, beta_factor, gamma_factor, delta_factor, tracking_limit, history_periods_used, forecast_horizon_periods, initialization_periods, periods_per_season, src_system, src_logsys, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_demand_forecast')

-- COMMAND ----------

SELECT 'fact_demand_forecast' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN forecast_model_key = -1 THEN 1 ELSE 0 END) AS forecast_model_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_demand_forecast')
