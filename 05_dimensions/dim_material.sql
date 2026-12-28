-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_material
-- MAGIC **General material data (MARA, MAKT): the same in every plant**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per material (MARA: material_number) |
-- MAGIC | Match key | material_number + src_client |
-- MAGIC | Surrogate key | material_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 42 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | material_master, material_description |
-- MAGIC | Columns still NULL (rule to confirm) | material_desc_upper_en, material_type_desc, material_group_desc, industry_sector_desc, division_desc, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom_desc |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') (
  material_key BIGINT,
  material_primary_key STRING,
  material_number STRING,
  material_desc_en STRING,
  material_desc_de STRING,
  material_desc_fr STRING,
  material_desc_es STRING,
  material_desc_upper_en STRING,
  ean_upc_number STRING,
  material_type STRING,
  material_type_desc STRING,
  material_group STRING,
  material_group_desc STRING,
  industry_sector STRING,
  industry_sector_desc STRING,
  division STRING,
  division_desc STRING,
  product_hierarchy STRING,
  prod_hier_lvl1 STRING,
  prod_hier_lvl2 STRING,
  prod_hier_lvl3 STRING,
  base_uom STRING,
  base_uom_desc STRING,
  order_uom STRING,
  gross_weight DECIMAL(13, 3),
  net_weight DECIMAL(13, 3),
  weight_unit STRING,
  volume DECIMAL(13, 3),
  volume_unit STRING,
  length DECIMAL(13, 3),
  width DECIMAL(13, 3),
  height DECIMAL(13, 3),
  dimension_unit STRING,
  transportation_group STRING,
  cross_plant_status STRING,
  cross_plant_status_valid_from DATE,
  batch_mgmt_indicator STRING,
  deletion_flag_central STRING,
  hazardous_material_number STRING,
  qm_procurement_active STRING,
  total_shelf_life_days INT,
  min_remaining_shelf_life_days INT,
  material_created_date DATE,
  material_created_by STRING,
  material_last_changed_by STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material') (
  material_key BIGINT,
  material_primary_key STRING,
  material_number STRING,
  material_desc_en STRING,
  material_desc_de STRING,
  material_desc_fr STRING,
  material_desc_es STRING,
  material_desc_upper_en STRING,
  ean_upc_number STRING,
  material_type STRING,
  material_type_desc STRING,
  material_group STRING,
  material_group_desc STRING,
  industry_sector STRING,
  industry_sector_desc STRING,
  division STRING,
  division_desc STRING,
  product_hierarchy STRING,
  prod_hier_lvl1 STRING,
  prod_hier_lvl2 STRING,
  prod_hier_lvl3 STRING,
  base_uom STRING,
  base_uom_desc STRING,
  order_uom STRING,
  gross_weight DECIMAL(13, 3),
  net_weight DECIMAL(13, 3),
  weight_unit STRING,
  volume DECIMAL(13, 3),
  volume_unit STRING,
  length DECIMAL(13, 3),
  width DECIMAL(13, 3),
  height DECIMAL(13, 3),
  dimension_unit STRING,
  transportation_group STRING,
  cross_plant_status STRING,
  cross_plant_status_valid_from DATE,
  batch_mgmt_indicator STRING,
  deletion_flag_central STRING,
  hazardous_material_number STRING,
  qm_procurement_active STRING,
  total_shelf_life_days INT,
  min_remaining_shelf_life_days INT,
  material_created_date DATE,
  material_created_by STRING,
  material_last_changed_by STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') (material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS material_key, '-1' AS material_primary_key, '-1' AS material_number, 'Unknown' AS material_desc_en, 'Unknown' AS material_desc_de, 'Unknown' AS material_desc_fr, 'Unknown' AS material_desc_es, 'Unknown' AS material_desc_upper_en, 'Unknown' AS ean_upc_number, 'Unknown' AS material_type, 'Unknown' AS material_type_desc, 'Unknown' AS material_group, 'Unknown' AS material_group_desc, 'Unknown' AS industry_sector, 'Unknown' AS industry_sector_desc, 'Unknown' AS division, 'Unknown' AS division_desc, 'Unknown' AS product_hierarchy, 'Unknown' AS prod_hier_lvl1, 'Unknown' AS prod_hier_lvl2, 'Unknown' AS prod_hier_lvl3, 'Unknown' AS base_uom, 'Unknown' AS base_uom_desc, 'Unknown' AS order_uom, CAST(NULL AS DECIMAL(13, 3)) AS gross_weight, CAST(NULL AS DECIMAL(13, 3)) AS net_weight, 'Unknown' AS weight_unit, CAST(NULL AS DECIMAL(13, 3)) AS volume, 'Unknown' AS volume_unit, CAST(NULL AS DECIMAL(13, 3)) AS length, CAST(NULL AS DECIMAL(13, 3)) AS width, CAST(NULL AS DECIMAL(13, 3)) AS height, 'Unknown' AS dimension_unit, 'Unknown' AS transportation_group, 'Unknown' AS cross_plant_status, CAST(NULL AS DATE) AS cross_plant_status_valid_from, 'Unknown' AS batch_mgmt_indicator, 'Unknown' AS deletion_flag_central, 'Unknown' AS hazardous_material_number, 'Unknown' AS qm_procurement_active, CAST(NULL AS INT) AS total_shelf_life_days, CAST(NULL AS INT) AS min_remaining_shelf_life_days, CAST(NULL AS DATE) AS material_created_date, 'Unknown' AS material_created_by, 'Unknown' AS material_last_changed_by, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS material_key, '-2' AS material_primary_key, '-2' AS material_number, 'Not applicable' AS material_desc_en, 'Not applicable' AS material_desc_de, 'Not applicable' AS material_desc_fr, 'Not applicable' AS material_desc_es, 'Not applicable' AS material_desc_upper_en, 'Not applicable' AS ean_upc_number, 'Not applicable' AS material_type, 'Not applicable' AS material_type_desc, 'Not applicable' AS material_group, 'Not applicable' AS material_group_desc, 'Not applicable' AS industry_sector, 'Not applicable' AS industry_sector_desc, 'Not applicable' AS division, 'Not applicable' AS division_desc, 'Not applicable' AS product_hierarchy, 'Not applicable' AS prod_hier_lvl1, 'Not applicable' AS prod_hier_lvl2, 'Not applicable' AS prod_hier_lvl3, 'Not applicable' AS base_uom, 'Not applicable' AS base_uom_desc, 'Not applicable' AS order_uom, CAST(NULL AS DECIMAL(13, 3)) AS gross_weight, CAST(NULL AS DECIMAL(13, 3)) AS net_weight, 'Not applicable' AS weight_unit, CAST(NULL AS DECIMAL(13, 3)) AS volume, 'Not applicable' AS volume_unit, CAST(NULL AS DECIMAL(13, 3)) AS length, CAST(NULL AS DECIMAL(13, 3)) AS width, CAST(NULL AS DECIMAL(13, 3)) AS height, 'Not applicable' AS dimension_unit, 'Not applicable' AS transportation_group, 'Not applicable' AS cross_plant_status, CAST(NULL AS DATE) AS cross_plant_status_valid_from, 'Not applicable' AS batch_mgmt_indicator, 'Not applicable' AS deletion_flag_central, 'Not applicable' AS hazardous_material_number, 'Not applicable' AS qm_procurement_active, CAST(NULL AS INT) AS total_shelf_life_days, CAST(NULL AS INT) AS min_remaining_shelf_life_days, CAST(NULL AS DATE) AS material_created_date, 'Not applicable' AS material_created_by, 'Not applicable' AS material_last_changed_by, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') t WHERE t.material_key = u.material_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material')
SELECT material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_material: One row per material (MARA: material_number)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): material_desc_upper_en, material_type_desc, material_group_desc, industry_sector_desc, division_desc, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom_desc
WITH base AS (
  SELECT
    b.material_number AS material_number,
    s1.material_description AS material_desc_en,
    s1.material_description AS material_desc_de,
    s1.material_description AS material_desc_fr,
    s1.material_description AS material_desc_es,
    b.ean_upc_number AS ean_upc_number,
    b.material_type AS material_type,
    b.material_group AS material_group,
    b.industry_sector AS industry_sector,
    b.division AS division,
    b.product_hierarchy AS product_hierarchy,
    b.base_uom AS base_uom,
    b.order_uom AS order_uom,
    b.gross_weight AS gross_weight,
    b.net_weight AS net_weight,
    b.weight_unit AS weight_unit,
    b.volume AS volume,
    b.volume_unit AS volume_unit,
    b.length AS length,
    b.width AS width,
    b.height AS height,
    b.dimension_unit AS dimension_unit,
    b.transportation_group AS transportation_group,
    b.cross_plant_status AS cross_plant_status,
    b.cross_plant_status_valid_from AS cross_plant_status_valid_from,
    b.batch_mgmt_indicator AS batch_mgmt_indicator,
    b.deletion_flag_central AS deletion_flag_central,
    b.hazardous_material_number AS hazardous_material_number,
    b.qm_procurement_active AS qm_procurement_active,
    b.total_shelf_life_days AS total_shelf_life_days,
    b.min_remaining_shelf_life_days AS min_remaining_shelf_life_days,
    b.material_created_date AS material_created_date,
    b.material_created_by AS material_created_by,
    b.material_last_changed_by AS material_last_changed_by
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, material_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_description') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.material_number = s1.material_number
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', material_number) AS material_primary_key,
  NULL AS material_desc_upper_en,
  NULL AS material_type_desc,
  NULL AS material_group_desc,
  NULL AS industry_sector_desc,
  NULL AS division_desc,
  NULL AS prod_hier_lvl1,
  NULL AS prod_hier_lvl2,
  NULL AS prod_hier_lvl3,
  NULL AS base_uom_desc
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.material_number ORDER BY stg.material_number) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.material_key, (SELECT COALESCE(MAX(material_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material')) + ROW_NUMBER() OVER (PARTITION BY (e.material_key IS NULL) ORDER BY s.material_number)) AS BIGINT) AS material_key,
    CAST(s.material_primary_key AS STRING) AS material_primary_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.material_desc_en AS STRING) AS material_desc_en,
    CAST(s.material_desc_de AS STRING) AS material_desc_de,
    CAST(s.material_desc_fr AS STRING) AS material_desc_fr,
    CAST(s.material_desc_es AS STRING) AS material_desc_es,
    CAST(s.material_desc_upper_en AS STRING) AS material_desc_upper_en,
    CAST(s.ean_upc_number AS STRING) AS ean_upc_number,
    CAST(s.material_type AS STRING) AS material_type,
    CAST(s.material_type_desc AS STRING) AS material_type_desc,
    CAST(s.material_group AS STRING) AS material_group,
    CAST(s.material_group_desc AS STRING) AS material_group_desc,
    CAST(s.industry_sector AS STRING) AS industry_sector,
    CAST(s.industry_sector_desc AS STRING) AS industry_sector_desc,
    CAST(s.division AS STRING) AS division,
    CAST(s.division_desc AS STRING) AS division_desc,
    CAST(s.product_hierarchy AS STRING) AS product_hierarchy,
    CAST(s.prod_hier_lvl1 AS STRING) AS prod_hier_lvl1,
    CAST(s.prod_hier_lvl2 AS STRING) AS prod_hier_lvl2,
    CAST(s.prod_hier_lvl3 AS STRING) AS prod_hier_lvl3,
    CAST(s.base_uom AS STRING) AS base_uom,
    CAST(s.base_uom_desc AS STRING) AS base_uom_desc,
    CAST(s.order_uom AS STRING) AS order_uom,
    CAST(s.gross_weight AS DECIMAL(13, 3)) AS gross_weight,
    CAST(s.net_weight AS DECIMAL(13, 3)) AS net_weight,
    CAST(s.weight_unit AS STRING) AS weight_unit,
    CAST(s.volume AS DECIMAL(13, 3)) AS volume,
    CAST(s.volume_unit AS STRING) AS volume_unit,
    CAST(s.length AS DECIMAL(13, 3)) AS length,
    CAST(s.width AS DECIMAL(13, 3)) AS width,
    CAST(s.height AS DECIMAL(13, 3)) AS height,
    CAST(s.dimension_unit AS STRING) AS dimension_unit,
    CAST(s.transportation_group AS STRING) AS transportation_group,
    CAST(s.cross_plant_status AS STRING) AS cross_plant_status,
    CAST(s.cross_plant_status_valid_from AS DATE) AS cross_plant_status_valid_from,
    CAST(s.batch_mgmt_indicator AS STRING) AS batch_mgmt_indicator,
    CAST(s.deletion_flag_central AS STRING) AS deletion_flag_central,
    CAST(s.hazardous_material_number AS STRING) AS hazardous_material_number,
    CAST(s.qm_procurement_active AS STRING) AS qm_procurement_active,
    CAST(s.total_shelf_life_days AS INT) AS total_shelf_life_days,
    CAST(s.min_remaining_shelf_life_days AS INT) AS min_remaining_shelf_life_days,
    CAST(s.material_created_date AS DATE) AS material_created_date,
    CAST(s.material_created_by AS STRING) AS material_created_by,
    CAST(s.material_last_changed_by AS STRING) AS material_last_changed_by
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') e ON e.material_number <=> s.material_number AND e.material_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(material_desc_en AS STRING), '~'), COALESCE(CAST(material_desc_de AS STRING), '~'), COALESCE(CAST(material_desc_fr AS STRING), '~'), COALESCE(CAST(material_desc_es AS STRING), '~'), COALESCE(CAST(material_desc_upper_en AS STRING), '~'), COALESCE(CAST(ean_upc_number AS STRING), '~'), COALESCE(CAST(material_type AS STRING), '~'), COALESCE(CAST(material_type_desc AS STRING), '~'), COALESCE(CAST(material_group AS STRING), '~'), COALESCE(CAST(material_group_desc AS STRING), '~'), COALESCE(CAST(industry_sector AS STRING), '~'), COALESCE(CAST(industry_sector_desc AS STRING), '~'), COALESCE(CAST(division AS STRING), '~'), COALESCE(CAST(division_desc AS STRING), '~'), COALESCE(CAST(product_hierarchy AS STRING), '~'), COALESCE(CAST(prod_hier_lvl1 AS STRING), '~'), COALESCE(CAST(prod_hier_lvl2 AS STRING), '~'), COALESCE(CAST(prod_hier_lvl3 AS STRING), '~'), COALESCE(CAST(base_uom AS STRING), '~'), COALESCE(CAST(base_uom_desc AS STRING), '~'), COALESCE(CAST(order_uom AS STRING), '~'), COALESCE(CAST(gross_weight AS STRING), '~'), COALESCE(CAST(net_weight AS STRING), '~'), COALESCE(CAST(weight_unit AS STRING), '~'), COALESCE(CAST(volume AS STRING), '~'), COALESCE(CAST(volume_unit AS STRING), '~'), COALESCE(CAST(length AS STRING), '~'), COALESCE(CAST(width AS STRING), '~'), COALESCE(CAST(height AS STRING), '~'), COALESCE(CAST(dimension_unit AS STRING), '~'), COALESCE(CAST(transportation_group AS STRING), '~'), COALESCE(CAST(cross_plant_status AS STRING), '~'), COALESCE(CAST(cross_plant_status_valid_from AS STRING), '~'), COALESCE(CAST(batch_mgmt_indicator AS STRING), '~'), COALESCE(CAST(deletion_flag_central AS STRING), '~'), COALESCE(CAST(hazardous_material_number AS STRING), '~'), COALESCE(CAST(qm_procurement_active AS STRING), '~'), COALESCE(CAST(total_shelf_life_days AS STRING), '~'), COALESCE(CAST(min_remaining_shelf_life_days AS STRING), '~'), COALESCE(CAST(material_created_date AS STRING), '~'), COALESCE(CAST(material_created_by AS STRING), '~'), COALESCE(CAST(material_last_changed_by AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material')) > 0, 'Source for dim_material is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_material') AS src
ON tgt.material_number <=> src.material_number AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.material_key = src.material_key,
    tgt.material_primary_key = src.material_primary_key,
    tgt.material_number = src.material_number,
    tgt.material_desc_en = src.material_desc_en,
    tgt.material_desc_de = src.material_desc_de,
    tgt.material_desc_fr = src.material_desc_fr,
    tgt.material_desc_es = src.material_desc_es,
    tgt.material_desc_upper_en = src.material_desc_upper_en,
    tgt.ean_upc_number = src.ean_upc_number,
    tgt.material_type = src.material_type,
    tgt.material_type_desc = src.material_type_desc,
    tgt.material_group = src.material_group,
    tgt.material_group_desc = src.material_group_desc,
    tgt.industry_sector = src.industry_sector,
    tgt.industry_sector_desc = src.industry_sector_desc,
    tgt.division = src.division,
    tgt.division_desc = src.division_desc,
    tgt.product_hierarchy = src.product_hierarchy,
    tgt.prod_hier_lvl1 = src.prod_hier_lvl1,
    tgt.prod_hier_lvl2 = src.prod_hier_lvl2,
    tgt.prod_hier_lvl3 = src.prod_hier_lvl3,
    tgt.base_uom = src.base_uom,
    tgt.base_uom_desc = src.base_uom_desc,
    tgt.order_uom = src.order_uom,
    tgt.gross_weight = src.gross_weight,
    tgt.net_weight = src.net_weight,
    tgt.weight_unit = src.weight_unit,
    tgt.volume = src.volume,
    tgt.volume_unit = src.volume_unit,
    tgt.length = src.length,
    tgt.width = src.width,
    tgt.height = src.height,
    tgt.dimension_unit = src.dimension_unit,
    tgt.transportation_group = src.transportation_group,
    tgt.cross_plant_status = src.cross_plant_status,
    tgt.cross_plant_status_valid_from = src.cross_plant_status_valid_from,
    tgt.batch_mgmt_indicator = src.batch_mgmt_indicator,
    tgt.deletion_flag_central = src.deletion_flag_central,
    tgt.hazardous_material_number = src.hazardous_material_number,
    tgt.qm_procurement_active = src.qm_procurement_active,
    tgt.total_shelf_life_days = src.total_shelf_life_days,
    tgt.min_remaining_shelf_life_days = src.min_remaining_shelf_life_days,
    tgt.material_created_date = src.material_created_date,
    tgt.material_created_by = src.material_created_by,
    tgt.material_last_changed_by = src.material_last_changed_by,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.material_key, src.material_primary_key, src.material_number, src.material_desc_en, src.material_desc_de, src.material_desc_fr, src.material_desc_es, src.material_desc_upper_en, src.ean_upc_number, src.material_type, src.material_type_desc, src.material_group, src.material_group_desc, src.industry_sector, src.industry_sector_desc, src.division, src.division_desc, src.product_hierarchy, src.prod_hier_lvl1, src.prod_hier_lvl2, src.prod_hier_lvl3, src.base_uom, src.base_uom_desc, src.order_uom, src.gross_weight, src.net_weight, src.weight_unit, src.volume, src.volume_unit, src.length, src.width, src.height, src.dimension_unit, src.transportation_group, src.cross_plant_status, src.cross_plant_status_valid_from, src.batch_mgmt_indicator, src.deletion_flag_central, src.hazardous_material_number, src.qm_procurement_active, src.total_shelf_life_days, src.min_remaining_shelf_life_days, src.material_created_date, src.material_created_by, src.material_last_changed_by, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.material_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_material' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN material_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material')
