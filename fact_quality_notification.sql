-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_quality_notification
-- MAGIC **Quality notifications at defect-line level**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per notification item (notification_id + notification_item_no) |
-- MAGIC | Match key | notification_id, notification_item_no + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 47 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | quality_notification_defect, quality_notification_header, quality_notification_cause, quality_notification_partner, dim_defect, dim_cause, dim_customer (twice: sold-to and ship-to) |
-- MAGIC | Columns still NULL (rule to confirm) | notification_item_no, notification_primary_key, created_date, notification_status_code, notification_status, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, sales_order_id, notification_type, internal_defect_qty, notification_count, ordered_quantity, defect_loc_ref ... |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification') (
  notification_id STRING,
  notification_item_no STRING,
  notification_primary_key STRING,
  created_date DATE,
  response_date DATE,
  notification_status_code STRING,
  notification_status STRING,
  material_number STRING,
  material_plant_code STRING,
  plant_code STRING,
  notification_type_code STRING,
  ref_notification_type_code STRING,
  defect_key BIGINT,
  cause_key BIGINT,
  cause_line_number STRING,
  defect_location_group_cd STRING,
  defect_location_cd STRING,
  defect_location_name STRING,
  dept_responsible_parnr STRING,
  op_div STRING,
  score_card STRING,
  op_div_region STRING,
  coordinator_parnr STRING,
  created_by STRING,
  vendor_id STRING,
  vendor_key INT,
  sold_to_customer_id BIGINT,
  ship_to_customer_id BIGINT,
  reference_notification_id STRING,
  sales_order_id STRING,
  sales_order_line_number STRING,
  purchase_order_number STRING,
  batch_lot_number STRING,
  distribution_channel_code STRING,
  void_code_group STRING,
  void_code STRING,
  notification_type STRING,
  external_defect_qty DECIMAL(13,3),
  internal_defect_qty DECIMAL(13,3),
  unit_of_measure STRING,
  complaint_qty DECIMAL(13,3),
  notification_count INT,
  request_date DATE,
  ordered_quantity INT,
  defect_loc_ref STRING,
  goods_issue_date DATE,
  customer_sic STRING,
  kam STRING,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_quality_notification') (
  notification_id STRING,
  notification_item_no STRING,
  notification_primary_key STRING,
  created_date DATE,
  response_date DATE,
  notification_status_code STRING,
  notification_status STRING,
  material_number STRING,
  material_plant_code STRING,
  plant_code STRING,
  notification_type_code STRING,
  ref_notification_type_code STRING,
  defect_key BIGINT,
  cause_key BIGINT,
  cause_line_number STRING,
  defect_location_group_cd STRING,
  defect_location_cd STRING,
  defect_location_name STRING,
  dept_responsible_parnr STRING,
  op_div STRING,
  score_card STRING,
  op_div_region STRING,
  coordinator_parnr STRING,
  created_by STRING,
  vendor_id STRING,
  vendor_key INT,
  sold_to_customer_id BIGINT,
  ship_to_customer_id BIGINT,
  reference_notification_id STRING,
  sales_order_id STRING,
  sales_order_line_number STRING,
  purchase_order_number STRING,
  batch_lot_number STRING,
  distribution_channel_code STRING,
  void_code_group STRING,
  void_code STRING,
  notification_type STRING,
  external_defect_qty DECIMAL(13,3),
  internal_defect_qty DECIMAL(13,3),
  unit_of_measure STRING,
  complaint_qty DECIMAL(13,3),
  notification_count INT,
  request_date DATE,
  ordered_quantity INT,
  defect_loc_ref STRING,
  goods_issue_date DATE,
  customer_sic STRING,
  kam STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_quality_notification')
SELECT notification_id, notification_item_no, notification_primary_key, created_date, response_date, notification_status_code, notification_status, material_number, material_plant_code, plant_code, notification_type_code, ref_notification_type_code, defect_key, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, created_by, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, reference_notification_id, sales_order_id, sales_order_line_number, purchase_order_number, batch_lot_number, distribution_channel_code, void_code_group, void_code, notification_type, external_defect_qty, internal_defect_qty, unit_of_measure, complaint_qty, notification_count, request_date, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic, kam, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_quality_notification: One row per notification item (notification_id + notification_item_no)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): notification_item_no, notification_primary_key, created_date, notification_status_code, notification_status, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, sales_order_id, notification_type, internal_defect_qty, notification_count, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic
WITH base AS (
  SELECT
    s1.notification_number AS notification_id,
    s1.created_on_date AS response_date,
    s1.material_number AS material_number,
    s1.material_number AS material_plant_code,
    s1.plant_code AS plant_code,
    s1.notification_type_code AS notification_type_code,
    s1.notification_type_code AS ref_notification_type_code,
    b.notification_item_number AS defect_key,
    s1.created_by_user AS created_by,
    s1.notification_number AS reference_notification_id,
    s1.sales_order_line_number AS sales_order_line_number,
    s1.purchase_order_number AS purchase_order_number,
    s1.batch_number AS batch_lot_number,
    s1.distribution_channel_code AS distribution_channel_code,
    s1.notification_code_group AS void_code_group,
    s1.notification_code AS void_code,
    s1.complaint_quantity AS external_defect_qty,
    s1.internal_defect_quantity AS unit_of_measure,
    s1.complaint_quantity AS complaint_qty,
    s1.request_date AS request_date,
    s2.partner_number AS kam
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_defect') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code, notification_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_header') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code AND b.notification_number = s1.notification_number
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_partner') t) x WHERE x._rn = 1) s2 ON b.client_code = s2.client_code
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  NULL AS notification_item_no,
  NULL AS notification_primary_key,
  NULL AS created_date,
  NULL AS notification_status_code,
  NULL AS notification_status,
  NULL AS cause_key,
  NULL AS cause_line_number,
  NULL AS defect_location_group_cd,
  NULL AS defect_location_cd,
  NULL AS defect_location_name,
  NULL AS dept_responsible_parnr,
  NULL AS op_div,
  NULL AS score_card,
  NULL AS op_div_region,
  NULL AS coordinator_parnr,
  NULL AS vendor_id,
  NULL AS vendor_key,
  NULL AS sold_to_customer_id,
  NULL AS ship_to_customer_id,
  NULL AS sales_order_id,
  NULL AS notification_type,
  NULL AS internal_defect_qty,
  NULL AS notification_count,
  NULL AS ordered_quantity,
  NULL AS defect_loc_ref,
  NULL AS goods_issue_date,
  NULL AS customer_sic
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.notification_id, stg.notification_item_no ORDER BY stg.notification_id) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.notification_id AS STRING) AS notification_id,
    CAST(s.notification_item_no AS STRING) AS notification_item_no,
    CAST(s.notification_primary_key AS STRING) AS notification_primary_key,
    CAST(s.created_date AS DATE) AS created_date,
    CAST(s.response_date AS DATE) AS response_date,
    CAST(s.notification_status_code AS STRING) AS notification_status_code,
    CAST(s.notification_status AS STRING) AS notification_status,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.material_plant_code AS STRING) AS material_plant_code,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.notification_type_code AS STRING) AS notification_type_code,
    CAST(s.ref_notification_type_code AS STRING) AS ref_notification_type_code,
    CAST(s.defect_key AS BIGINT) AS defect_key,
    CAST(s.cause_key AS BIGINT) AS cause_key,
    CAST(s.cause_line_number AS STRING) AS cause_line_number,
    CAST(s.defect_location_group_cd AS STRING) AS defect_location_group_cd,
    CAST(s.defect_location_cd AS STRING) AS defect_location_cd,
    CAST(s.defect_location_name AS STRING) AS defect_location_name,
    CAST(s.dept_responsible_parnr AS STRING) AS dept_responsible_parnr,
    CAST(s.op_div AS STRING) AS op_div,
    CAST(s.score_card AS STRING) AS score_card,
    CAST(s.op_div_region AS STRING) AS op_div_region,
    CAST(s.coordinator_parnr AS STRING) AS coordinator_parnr,
    CAST(s.created_by AS STRING) AS created_by,
    CAST(s.vendor_id AS STRING) AS vendor_id,
    CAST(s.vendor_key AS INT) AS vendor_key,
    CAST(s.sold_to_customer_id AS BIGINT) AS sold_to_customer_id,
    CAST(s.ship_to_customer_id AS BIGINT) AS ship_to_customer_id,
    CAST(s.reference_notification_id AS STRING) AS reference_notification_id,
    CAST(s.sales_order_id AS STRING) AS sales_order_id,
    CAST(s.sales_order_line_number AS STRING) AS sales_order_line_number,
    CAST(s.purchase_order_number AS STRING) AS purchase_order_number,
    CAST(s.batch_lot_number AS STRING) AS batch_lot_number,
    CAST(s.distribution_channel_code AS STRING) AS distribution_channel_code,
    CAST(s.void_code_group AS STRING) AS void_code_group,
    CAST(s.void_code AS STRING) AS void_code,
    CAST(s.notification_type AS STRING) AS notification_type,
    CAST(s.external_defect_qty AS DECIMAL(13,3)) AS external_defect_qty,
    CAST(s.internal_defect_qty AS DECIMAL(13,3)) AS internal_defect_qty,
    CAST(s.unit_of_measure AS STRING) AS unit_of_measure,
    CAST(s.complaint_qty AS DECIMAL(13,3)) AS complaint_qty,
    CAST(s.notification_count AS INT) AS notification_count,
    CAST(s.request_date AS DATE) AS request_date,
    CAST(s.ordered_quantity AS INT) AS ordered_quantity,
    CAST(s.defect_loc_ref AS STRING) AS defect_loc_ref,
    CAST(s.goods_issue_date AS DATE) AS goods_issue_date,
    CAST(s.customer_sic AS STRING) AS customer_sic,
    CAST(s.kam AS STRING) AS kam
  FROM dedup s
  

)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(notification_id AS STRING), '~'), COALESCE(CAST(notification_item_no AS STRING), '~'), COALESCE(CAST(created_date AS STRING), '~'), COALESCE(CAST(response_date AS STRING), '~'), COALESCE(CAST(notification_status_code AS STRING), '~'), COALESCE(CAST(notification_status AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(material_plant_code AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(notification_type_code AS STRING), '~'), COALESCE(CAST(ref_notification_type_code AS STRING), '~'), COALESCE(CAST(defect_key AS STRING), '~'), COALESCE(CAST(cause_key AS STRING), '~'), COALESCE(CAST(cause_line_number AS STRING), '~'), COALESCE(CAST(defect_location_group_cd AS STRING), '~'), COALESCE(CAST(defect_location_cd AS STRING), '~'), COALESCE(CAST(defect_location_name AS STRING), '~'), COALESCE(CAST(dept_responsible_parnr AS STRING), '~'), COALESCE(CAST(op_div AS STRING), '~'), COALESCE(CAST(score_card AS STRING), '~'), COALESCE(CAST(op_div_region AS STRING), '~'), COALESCE(CAST(coordinator_parnr AS STRING), '~'), COALESCE(CAST(created_by AS STRING), '~'), COALESCE(CAST(vendor_id AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(sold_to_customer_id AS STRING), '~'), COALESCE(CAST(ship_to_customer_id AS STRING), '~'), COALESCE(CAST(reference_notification_id AS STRING), '~'), COALESCE(CAST(sales_order_id AS STRING), '~'), COALESCE(CAST(sales_order_line_number AS STRING), '~'), COALESCE(CAST(purchase_order_number AS STRING), '~'), COALESCE(CAST(batch_lot_number AS STRING), '~'), COALESCE(CAST(distribution_channel_code AS STRING), '~'), COALESCE(CAST(void_code_group AS STRING), '~'), COALESCE(CAST(void_code AS STRING), '~'), COALESCE(CAST(notification_type AS STRING), '~'), COALESCE(CAST(external_defect_qty AS STRING), '~'), COALESCE(CAST(internal_defect_qty AS STRING), '~'), COALESCE(CAST(unit_of_measure AS STRING), '~'), COALESCE(CAST(complaint_qty AS STRING), '~'), COALESCE(CAST(notification_count AS STRING), '~'), COALESCE(CAST(request_date AS STRING), '~'), COALESCE(CAST(ordered_quantity AS STRING), '~'), COALESCE(CAST(defect_loc_ref AS STRING), '~'), COALESCE(CAST(goods_issue_date AS STRING), '~'), COALESCE(CAST(customer_sic AS STRING), '~'), COALESCE(CAST(kam AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_quality_notification')) > 0, 'Source for fact_quality_notification is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_quality_notification') AS src
ON tgt.notification_id <=> src.notification_id AND tgt.notification_item_no <=> src.notification_item_no AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.notification_id = src.notification_id,
    tgt.notification_item_no = src.notification_item_no,
    tgt.notification_primary_key = src.notification_primary_key,
    tgt.created_date = src.created_date,
    tgt.response_date = src.response_date,
    tgt.notification_status_code = src.notification_status_code,
    tgt.notification_status = src.notification_status,
    tgt.material_number = src.material_number,
    tgt.material_plant_code = src.material_plant_code,
    tgt.plant_code = src.plant_code,
    tgt.notification_type_code = src.notification_type_code,
    tgt.ref_notification_type_code = src.ref_notification_type_code,
    tgt.defect_key = src.defect_key,
    tgt.cause_key = src.cause_key,
    tgt.cause_line_number = src.cause_line_number,
    tgt.defect_location_group_cd = src.defect_location_group_cd,
    tgt.defect_location_cd = src.defect_location_cd,
    tgt.defect_location_name = src.defect_location_name,
    tgt.dept_responsible_parnr = src.dept_responsible_parnr,
    tgt.op_div = src.op_div,
    tgt.score_card = src.score_card,
    tgt.op_div_region = src.op_div_region,
    tgt.coordinator_parnr = src.coordinator_parnr,
    tgt.created_by = src.created_by,
    tgt.vendor_id = src.vendor_id,
    tgt.vendor_key = src.vendor_key,
    tgt.sold_to_customer_id = src.sold_to_customer_id,
    tgt.ship_to_customer_id = src.ship_to_customer_id,
    tgt.reference_notification_id = src.reference_notification_id,
    tgt.sales_order_id = src.sales_order_id,
    tgt.sales_order_line_number = src.sales_order_line_number,
    tgt.purchase_order_number = src.purchase_order_number,
    tgt.batch_lot_number = src.batch_lot_number,
    tgt.distribution_channel_code = src.distribution_channel_code,
    tgt.void_code_group = src.void_code_group,
    tgt.void_code = src.void_code,
    tgt.notification_type = src.notification_type,
    tgt.external_defect_qty = src.external_defect_qty,
    tgt.internal_defect_qty = src.internal_defect_qty,
    tgt.unit_of_measure = src.unit_of_measure,
    tgt.complaint_qty = src.complaint_qty,
    tgt.notification_count = src.notification_count,
    tgt.request_date = src.request_date,
    tgt.ordered_quantity = src.ordered_quantity,
    tgt.defect_loc_ref = src.defect_loc_ref,
    tgt.goods_issue_date = src.goods_issue_date,
    tgt.customer_sic = src.customer_sic,
    tgt.kam = src.kam,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (notification_id, notification_item_no, notification_primary_key, created_date, response_date, notification_status_code, notification_status, material_number, material_plant_code, plant_code, notification_type_code, ref_notification_type_code, defect_key, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, created_by, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, reference_notification_id, sales_order_id, sales_order_line_number, purchase_order_number, batch_lot_number, distribution_channel_code, void_code_group, void_code, notification_type, external_defect_qty, internal_defect_qty, unit_of_measure, complaint_qty, notification_count, request_date, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic, kam, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.notification_id, src.notification_item_no, src.notification_primary_key, src.created_date, src.response_date, src.notification_status_code, src.notification_status, src.material_number, src.material_plant_code, src.plant_code, src.notification_type_code, src.ref_notification_type_code, src.defect_key, src.cause_key, src.cause_line_number, src.defect_location_group_cd, src.defect_location_cd, src.defect_location_name, src.dept_responsible_parnr, src.op_div, src.score_card, src.op_div_region, src.coordinator_parnr, src.created_by, src.vendor_id, src.vendor_key, src.sold_to_customer_id, src.ship_to_customer_id, src.reference_notification_id, src.sales_order_id, src.sales_order_line_number, src.purchase_order_number, src.batch_lot_number, src.distribution_channel_code, src.void_code_group, src.void_code, src.notification_type, src.external_defect_qty, src.internal_defect_qty, src.unit_of_measure, src.complaint_qty, src.notification_count, src.request_date, src.ordered_quantity, src.defect_loc_ref, src.goods_issue_date, src.customer_sic, src.kam, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_quality_notification' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification')
