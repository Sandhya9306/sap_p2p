-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_material_plant
-- MAGIC **Plant-level material data (MARC), forecast and valuation (MBEW)**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per material + plant (+ valuation type where split valuation applies) |
-- MAGIC | Match key | material_number, plant_code, valuation_type + src_client |
-- MAGIC | Surrogate key | material_plant_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 47 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_plant, forecast_parameters, material_valuation |
-- MAGIC | Columns still NULL (rule to confirm) | material_key, mrp_type_desc, total_replenish_days, origin_plant, abc_indicator_desc, plant_material_status_desc, is_batch_mgmt_reqd, is_discontinued, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, valuation_price, material_last_changed_date |
-- MAGIC
-- MAGIC **What running this notebook does:** (1) creates the gold schema and this table if they do not exist, (2) adds the unknown members -1 and -2, (3) builds the rows from Silver (with the row hash) into a staging table in `<gold>_stage`, (4) MERGEs: matched with a different hash = UPDATE, not matched = INSERT, missing in source = soft delete, (5) shows checks.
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
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material_plant') (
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
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') (material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS material_plant_key, CAST(NULL AS BIGINT) AS material_key, '-1' AS material_plant_primary_key, '-1' AS material_number, '-1' AS plant_code, '-1' AS valuation_type, 'Unknown' AS mrp_type, 'Unknown' AS mrp_type_desc, 'Unknown' AS mrp_controller, 'Unknown' AS mrp_group_code, 'Unknown' AS purchasing_group, CAST(NULL AS DECIMAL(3, 0)) AS planned_delivery_days, CAST(NULL AS DECIMAL(3, 0)) AS gr_processing_days, CAST(NULL AS DECIMAL(5, 1)) AS total_replenish_days, CAST(NULL AS DECIMAL(13, 3)) AS safety_stock_qty, CAST(NULL AS DECIMAL(13, 3)) AS reorder_point_qty, CAST(NULL AS DECIMAL(13, 3)) AS min_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS max_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS fixed_lot_size, 'Unknown' AS special_procurement_type, 'Unknown' AS procurement_type_code, 'Unknown' AS origin_plant, 'Unknown' AS default_storage_location, 'Unknown' AS production_storage_location, 'Unknown' AS production_supervisor, 'Unknown' AS abc_indicator, 'Unknown' AS abc_indicator_desc, 'Unknown' AS availability_check_group, 'Unknown' AS alternative_bom, 'Unknown' AS bom_usage, CAST(NULL AS INT) AS planning_time_fence_days, CAST(NULL AS DECIMAL(13, 2)) AS basic_value, 'Unknown' AS plant_material_status, 'Unknown' AS plant_material_status_desc, CAST(NULL AS DATE) AS plant_status_valid_from, 'Unknown' AS is_batch_mgmt_reqd, 'Unknown' AS discontinuation_indicator, 'Unknown' AS is_discontinued, CAST(NULL AS DATE) AS discontinuation_date, 'Unknown' AS successor_material, 'Unknown' AS deletion_flag_plant, 'Unknown' AS is_deletion_flagged, 'Unknown' AS is_hazardous_material, 'Unknown' AS is_qm_procurement_active, 'Unknown' AS qi_stock_indicator, CAST(NULL AS DECIMAL(13,4)) AS standard_price, CAST(NULL AS DECIMAL(13,4)) AS moving_avg_price, CAST(NULL AS DECIMAL(5,0)) AS price_unit, 'Unknown' AS price_control, 'Unknown' AS valuation_class, CAST(NULL AS DECIMAL(13,4)) AS valuation_price, CAST(NULL AS DATE) AS material_last_changed_date, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS material_plant_key, CAST(NULL AS BIGINT) AS material_key, '-2' AS material_plant_primary_key, '-2' AS material_number, '-2' AS plant_code, '-2' AS valuation_type, 'Not applicable' AS mrp_type, 'Not applicable' AS mrp_type_desc, 'Not applicable' AS mrp_controller, 'Not applicable' AS mrp_group_code, 'Not applicable' AS purchasing_group, CAST(NULL AS DECIMAL(3, 0)) AS planned_delivery_days, CAST(NULL AS DECIMAL(3, 0)) AS gr_processing_days, CAST(NULL AS DECIMAL(5, 1)) AS total_replenish_days, CAST(NULL AS DECIMAL(13, 3)) AS safety_stock_qty, CAST(NULL AS DECIMAL(13, 3)) AS reorder_point_qty, CAST(NULL AS DECIMAL(13, 3)) AS min_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS max_lot_size, CAST(NULL AS DECIMAL(13, 3)) AS fixed_lot_size, 'Not applicable' AS special_procurement_type, 'Not applicable' AS procurement_type_code, 'Not applicable' AS origin_plant, 'Not applicable' AS default_storage_location, 'Not applicable' AS production_storage_location, 'Not applicable' AS production_supervisor, 'Not applicable' AS abc_indicator, 'Not applicable' AS abc_indicator_desc, 'Not applicable' AS availability_check_group, 'Not applicable' AS alternative_bom, 'Not applicable' AS bom_usage, CAST(NULL AS INT) AS planning_time_fence_days, CAST(NULL AS DECIMAL(13, 2)) AS basic_value, 'Not applicable' AS plant_material_status, 'Not applicable' AS plant_material_status_desc, CAST(NULL AS DATE) AS plant_status_valid_from, 'Not applicable' AS is_batch_mgmt_reqd, 'Not applicable' AS discontinuation_indicator, 'Not applicable' AS is_discontinued, CAST(NULL AS DATE) AS discontinuation_date, 'Not applicable' AS successor_material, 'Not applicable' AS deletion_flag_plant, 'Not applicable' AS is_deletion_flagged, 'Not applicable' AS is_hazardous_material, 'Not applicable' AS is_qm_procurement_active, 'Not applicable' AS qi_stock_indicator, CAST(NULL AS DECIMAL(13,4)) AS standard_price, CAST(NULL AS DECIMAL(13,4)) AS moving_avg_price, CAST(NULL AS DECIMAL(5,0)) AS price_unit, 'Not applicable' AS price_control, 'Not applicable' AS valuation_class, CAST(NULL AS DECIMAL(13,4)) AS valuation_price, CAST(NULL AS DATE) AS material_last_changed_date, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') t WHERE t.material_plant_key = u.material_plant_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material_plant')
SELECT material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_material_plant: One row per material + plant (+ valuation type where split valuation applies)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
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
    CAST(COALESCE(e.material_plant_key, (SELECT COALESCE(MAX(material_plant_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant')) + ROW_NUMBER() OVER (PARTITION BY (e.material_plant_key IS NULL) ORDER BY s.material_number, s.plant_code, s.valuation_type)) AS BIGINT) AS material_plant_key,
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
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') e ON e.material_number <=> s.material_number AND e.plant_code <=> s.plant_code AND e.valuation_type <=> s.valuation_type AND e.material_plant_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(mrp_type AS STRING), '~'), COALESCE(CAST(mrp_type_desc AS STRING), '~'), COALESCE(CAST(mrp_controller AS STRING), '~'), COALESCE(CAST(mrp_group_code AS STRING), '~'), COALESCE(CAST(purchasing_group AS STRING), '~'), COALESCE(CAST(planned_delivery_days AS STRING), '~'), COALESCE(CAST(gr_processing_days AS STRING), '~'), COALESCE(CAST(total_replenish_days AS STRING), '~'), COALESCE(CAST(safety_stock_qty AS STRING), '~'), COALESCE(CAST(reorder_point_qty AS STRING), '~'), COALESCE(CAST(min_lot_size AS STRING), '~'), COALESCE(CAST(max_lot_size AS STRING), '~'), COALESCE(CAST(fixed_lot_size AS STRING), '~'), COALESCE(CAST(special_procurement_type AS STRING), '~'), COALESCE(CAST(procurement_type_code AS STRING), '~'), COALESCE(CAST(origin_plant AS STRING), '~'), COALESCE(CAST(default_storage_location AS STRING), '~'), COALESCE(CAST(production_storage_location AS STRING), '~'), COALESCE(CAST(production_supervisor AS STRING), '~'), COALESCE(CAST(abc_indicator AS STRING), '~'), COALESCE(CAST(abc_indicator_desc AS STRING), '~'), COALESCE(CAST(availability_check_group AS STRING), '~'), COALESCE(CAST(alternative_bom AS STRING), '~'), COALESCE(CAST(bom_usage AS STRING), '~'), COALESCE(CAST(planning_time_fence_days AS STRING), '~'), COALESCE(CAST(basic_value AS STRING), '~'), COALESCE(CAST(plant_material_status AS STRING), '~'), COALESCE(CAST(plant_material_status_desc AS STRING), '~'), COALESCE(CAST(plant_status_valid_from AS STRING), '~'), COALESCE(CAST(is_batch_mgmt_reqd AS STRING), '~'), COALESCE(CAST(discontinuation_indicator AS STRING), '~'), COALESCE(CAST(is_discontinued AS STRING), '~'), COALESCE(CAST(discontinuation_date AS STRING), '~'), COALESCE(CAST(successor_material AS STRING), '~'), COALESCE(CAST(deletion_flag_plant AS STRING), '~'), COALESCE(CAST(is_deletion_flagged AS STRING), '~'), COALESCE(CAST(is_hazardous_material AS STRING), '~'), COALESCE(CAST(is_qm_procurement_active AS STRING), '~'), COALESCE(CAST(qi_stock_indicator AS STRING), '~'), COALESCE(CAST(standard_price AS STRING), '~'), COALESCE(CAST(moving_avg_price AS STRING), '~'), COALESCE(CAST(price_unit AS STRING), '~'), COALESCE(CAST(price_control AS STRING), '~'), COALESCE(CAST(valuation_class AS STRING), '~'), COALESCE(CAST(valuation_price AS STRING), '~'), COALESCE(CAST(material_last_changed_date AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material_plant')) > 0, 'Source for dim_material_plant is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material_plant') AS src
ON tgt.material_number <=> src.material_number AND tgt.plant_code <=> src.plant_code AND tgt.valuation_type <=> src.valuation_type AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.material_plant_key = src.material_plant_key,
    tgt.material_key = src.material_key,
    tgt.material_plant_primary_key = src.material_plant_primary_key,
    tgt.material_number = src.material_number,
    tgt.plant_code = src.plant_code,
    tgt.valuation_type = src.valuation_type,
    tgt.mrp_type = src.mrp_type,
    tgt.mrp_type_desc = src.mrp_type_desc,
    tgt.mrp_controller = src.mrp_controller,
    tgt.mrp_group_code = src.mrp_group_code,
    tgt.purchasing_group = src.purchasing_group,
    tgt.planned_delivery_days = src.planned_delivery_days,
    tgt.gr_processing_days = src.gr_processing_days,
    tgt.total_replenish_days = src.total_replenish_days,
    tgt.safety_stock_qty = src.safety_stock_qty,
    tgt.reorder_point_qty = src.reorder_point_qty,
    tgt.min_lot_size = src.min_lot_size,
    tgt.max_lot_size = src.max_lot_size,
    tgt.fixed_lot_size = src.fixed_lot_size,
    tgt.special_procurement_type = src.special_procurement_type,
    tgt.procurement_type_code = src.procurement_type_code,
    tgt.origin_plant = src.origin_plant,
    tgt.default_storage_location = src.default_storage_location,
    tgt.production_storage_location = src.production_storage_location,
    tgt.production_supervisor = src.production_supervisor,
    tgt.abc_indicator = src.abc_indicator,
    tgt.abc_indicator_desc = src.abc_indicator_desc,
    tgt.availability_check_group = src.availability_check_group,
    tgt.alternative_bom = src.alternative_bom,
    tgt.bom_usage = src.bom_usage,
    tgt.planning_time_fence_days = src.planning_time_fence_days,
    tgt.basic_value = src.basic_value,
    tgt.plant_material_status = src.plant_material_status,
    tgt.plant_material_status_desc = src.plant_material_status_desc,
    tgt.plant_status_valid_from = src.plant_status_valid_from,
    tgt.is_batch_mgmt_reqd = src.is_batch_mgmt_reqd,
    tgt.discontinuation_indicator = src.discontinuation_indicator,
    tgt.is_discontinued = src.is_discontinued,
    tgt.discontinuation_date = src.discontinuation_date,
    tgt.successor_material = src.successor_material,
    tgt.deletion_flag_plant = src.deletion_flag_plant,
    tgt.is_deletion_flagged = src.is_deletion_flagged,
    tgt.is_hazardous_material = src.is_hazardous_material,
    tgt.is_qm_procurement_active = src.is_qm_procurement_active,
    tgt.qi_stock_indicator = src.qi_stock_indicator,
    tgt.standard_price = src.standard_price,
    tgt.moving_avg_price = src.moving_avg_price,
    tgt.price_unit = src.price_unit,
    tgt.price_control = src.price_control,
    tgt.valuation_class = src.valuation_class,
    tgt.valuation_price = src.valuation_price,
    tgt.material_last_changed_date = src.material_last_changed_date,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (material_plant_key, material_key, material_plant_primary_key, material_number, plant_code, valuation_type, mrp_type, mrp_type_desc, mrp_controller, mrp_group_code, purchasing_group, planned_delivery_days, gr_processing_days, total_replenish_days, safety_stock_qty, reorder_point_qty, min_lot_size, max_lot_size, fixed_lot_size, special_procurement_type, procurement_type_code, origin_plant, default_storage_location, production_storage_location, production_supervisor, abc_indicator, abc_indicator_desc, availability_check_group, alternative_bom, bom_usage, planning_time_fence_days, basic_value, plant_material_status, plant_material_status_desc, plant_status_valid_from, is_batch_mgmt_reqd, discontinuation_indicator, is_discontinued, discontinuation_date, successor_material, deletion_flag_plant, is_deletion_flagged, is_hazardous_material, is_qm_procurement_active, qi_stock_indicator, standard_price, moving_avg_price, price_unit, price_control, valuation_class, valuation_price, material_last_changed_date, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.material_plant_key, src.material_key, src.material_plant_primary_key, src.material_number, src.plant_code, src.valuation_type, src.mrp_type, src.mrp_type_desc, src.mrp_controller, src.mrp_group_code, src.purchasing_group, src.planned_delivery_days, src.gr_processing_days, src.total_replenish_days, src.safety_stock_qty, src.reorder_point_qty, src.min_lot_size, src.max_lot_size, src.fixed_lot_size, src.special_procurement_type, src.procurement_type_code, src.origin_plant, src.default_storage_location, src.production_storage_location, src.production_supervisor, src.abc_indicator, src.abc_indicator_desc, src.availability_check_group, src.alternative_bom, src.bom_usage, src.planning_time_fence_days, src.basic_value, src.plant_material_status, src.plant_material_status_desc, src.plant_status_valid_from, src.is_batch_mgmt_reqd, src.discontinuation_indicator, src.is_discontinued, src.discontinuation_date, src.successor_material, src.deletion_flag_plant, src.is_deletion_flagged, src.is_hazardous_material, src.is_qm_procurement_active, src.qi_stock_indicator, src.standard_price, src.moving_avg_price, src.price_unit, src.price_control, src.valuation_class, src.valuation_price, src.material_last_changed_date, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.material_plant_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_material_plant' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN material_plant_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant')
