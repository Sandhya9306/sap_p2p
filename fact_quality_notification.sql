-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_quality_notification
-- MAGIC **Quality notifications at defect-line level**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_quality_notification`: Quality notifications at defect-line level |
-- MAGIC | Object type | Fact: Accumulating snapshot (notification to completion) |
-- MAGIC | Grain | One row per notification item (notification_id + notification_item_no) |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `notification_id` + `notification_item_no` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `notification_id` + `notification_item_no` + `src_client` |
-- MAGIC | Readable primary key | notification_id + notification_item_no + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 48 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `quality_notification_defect` (QMFE): Base table: notification items (defect lines)<br>`quality_notification_header` (QMEL): Notification header: dates, status, material, quantities<br>`quality_notification_cause` (QMUR): Cause lines<br>`quality_notification_partner` (IHPA (confirm)): Partner roles ZD, KU, VN, AG, WE<br>`dim_defect` (gold table): Gold table the fact also reads<br>`dim_cause` (gold table): Gold table the fact also reads<br>`dim_customer (twice: sold-to and ship-to)` (gold table): Gold table the fact also reads |
-- MAGIC | Dimension keys (foreign keys) | none |
-- MAGIC | Degenerate dimensions | `notification_id`, `notification_item_no`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 3 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Accumulating snapshot (notification to completion); atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. Accumulating snapshot: the same row is UPDATED as each milestone date is filled (Type 1 on the fact), with lag measures between milestones. |
-- MAGIC | KPIs fed | 9 Supplier PPM (supporting)<br>11 Quality issue closure rate (primary)<br>12 Average response time (primary)<br>14 Quality score (supporting)<br>29 Total notifications (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | notification_item_no, notification_primary_key, created_date, notification_status_code, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, sales_order_id, notification_type, internal_defect_qty, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic |
-- MAGIC | KPI calculation (from the columns of this table) | 11 Quality issue closure rate: SUM(is_closed x notification_count) / SUM(notification_count); closed = the notification has tasks and every task has a completion date [Ready (assumption)]<br>12 Average response time: SUM(datediff(response_date, request_date)) / COUNT(*), notifications with notification_count = 1 and a response_date [Ready]<br>29 Total notifications: SUM(notification_count); month of request_date [Ready] |
-- MAGIC | Fact behaviour | The notification row is updated as its status and dates change. |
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
-- MAGIC | `notification_id` | STRING | Keys | quality_notification_header / QMNUM | Notification number. notification_id |
-- MAGIC | `notification_item_no` | STRING | Keys | quality_notification_header / FENUM | Item number. notification_item_no |
-- MAGIC | `notification_primary_key` | STRING | Keys | gold | Derived in gold: notification primary key. Business key concatenation |
-- MAGIC | `created_date` | DATE | Dates | quality_notification_header / QMDAT / ERDAT | Created date. created_date |
-- MAGIC | `response_date` | DATE | Dates | quality_notification_header / ERDAT | Response date. response_date |
-- MAGIC | `notification_status_code` | STRING | Codes and text | quality_notification_header / JEST-STAT | Notification status code. notification_status_code |
-- MAGIC | `notification_status` | STRING | Codes and text | quality_notification_header / TJ02T-TXT04 | Closed when every task has a completion date, else Open |
-- MAGIC | `material_number` | STRING | Codes and text | quality_notification_header / MATNR | Material number. material_number |
-- MAGIC | `material_plant_code` | STRING | Codes and text | quality_notification_header / MATNR + WERKS | Material and plant. material_plant_code |
-- MAGIC | `plant_code` | STRING | Codes and text | quality_notification_header / WERKS | Plant. plant_code |
-- MAGIC | `notification_type_code` | STRING | Codes and text | quality_notification_header / QMART | Notification type. notification_type_code |
-- MAGIC | `ref_notification_type_code` | STRING | Codes and text | quality_notification_header / QMART | Reference notification type. ref_notification_type_code |
-- MAGIC | `defect_key` | BIGINT | Keys | quality_notification_defect / cause / FENUM | Defect item key. Item and cause keys (QMFE / QMUR) |
-- MAGIC | `cause_key` | BIGINT | Keys | quality_notification_defect / cause / URNUM | Cause key. Item and cause keys (QMFE / QMUR) |
-- MAGIC | `cause_line_number` | STRING | Keys | quality_notification_defect / cause / URNUM | Cause line number. Item and cause keys (QMFE / QMUR) |
-- MAGIC | `defect_location_group_cd` | STRING | Codes and text | quality_notification_header / OTGRP | Defect location group. defect_location_group_cd |
-- MAGIC | `defect_location_cd` | STRING | Codes and text | quality_notification_header / OTEIL | Defect location code. defect_location_cd |
-- MAGIC | `defect_location_name` | STRING | Codes and text | quality_notification_header / QPCT-KURZTEXT | Defect location text. defect_location_name |
-- MAGIC | `dept_responsible_parnr` | STRING | Codes and text | quality_notification_header / PARNR | Responsible department partner. dept_responsible_parnr |
-- MAGIC | `op_div` | STRING | Codes and text | quality_notification_header | Derived in gold: op div. op_div |
-- MAGIC | `score_card` | STRING | Codes and text | quality_notification_header | Derived in gold: score card. score_card |
-- MAGIC | `op_div_region` | STRING | Codes and text | quality_notification_header | Derived in gold: op div region. op_div_region |
-- MAGIC | `coordinator_parnr` | STRING | Codes and text | quality_notification_header / PARNR | Coordinator partner. coordinator_parnr |
-- MAGIC | `created_by` | STRING | Codes and text | quality_notification_header / ERNAM | Created by. created_by |
-- MAGIC | `vendor_id` | STRING | Codes and text | quality_notification_partner / LIFNUM | Vendor in notification. Partner function value (IHPA) |
-- MAGIC | `vendor_key` | INT | Keys | quality_notification_partner | Added from dbo.dim_vendor. Partner function value (IHPA) |
-- MAGIC | `sold_to_customer_id` | BIGINT | Measures and counts | quality_notification_partner / KUNUM | Sold-to customer. Partner function value (IHPA) |
-- MAGIC | `ship_to_customer_id` | BIGINT | Measures and counts | quality_notification_partner / KUNWE | Ship-to customer. Partner function value (IHPA) |
-- MAGIC | `reference_notification_id` | STRING | Codes and text | quality_notification_header / QMNUM | Reference notification. reference_notification_id |
-- MAGIC | `sales_order_id` | STRING | Codes and text | quality_notification_header / VBELN | Sales order. sales_order_id |
-- MAGIC | `sales_order_line_number` | STRING | Codes and text | quality_notification_header / POSNR | Sales order item. sales_order_line_number |
-- MAGIC | `purchase_order_number` | STRING | Codes and text | quality_notification_header / EBELN | Purchase order. purchase_order_number |
-- MAGIC | `batch_lot_number` | STRING | Codes and text | quality_notification_header / CHARG | Batch. batch_lot_number |
-- MAGIC | `distribution_channel_code` | STRING | Codes and text | quality_notification_header / VTWEG | Distribution channel. distribution_channel_code |
-- MAGIC | `void_code_group` | STRING | Codes and text | quality_notification_header / QMGRP | Code group. void_code_group |
-- MAGIC | `void_code` | STRING | Codes and text | quality_notification_header / QMCOD | Code. void_code |
-- MAGIC | `notification_type` | STRING | Codes and text | quality_notification_header / TQ80T-QMARTX | Notification type text. notification_type |
-- MAGIC | `external_defect_qty` | DECIMAL(13,3) | Measures and counts | quality_notification_header / RKMNG | External defect quantity. external_defect_qty |
-- MAGIC | `internal_defect_qty` | DECIMAL(13,3) | Measures and counts | quality_notification_header / FEQUA | Internal defect quantity. internal_defect_qty |
-- MAGIC | `unit_of_measure` | STRING | Codes and text | quality_notification_header / MGEIG | Unit of measure. unit_of_measure |
-- MAGIC | `complaint_qty` | DECIMAL(13,3) | Measures and counts | quality_notification_header / RKMNG | Complaint quantity. complaint_qty |
-- MAGIC | `notification_count` | INT | Measures and counts | calculated in gold | 1 on the first defect row of each notification, else 0 (counts notifications) |
-- MAGIC | `request_date` | DATE | Dates | quality_notification_header / LTRMN | Request / required date. request_date |
-- MAGIC | `ordered_quantity` | INT | Measures and counts | quality_notification_header / KDMAT / MENGE | Ordered quantity. ordered_quantity |
-- MAGIC | `defect_loc_ref` | STRING | Codes and text | quality_notification_header | Derived in gold: defect loc ref. defect_loc_ref |
-- MAGIC | `goods_issue_date` | DATE | Dates | quality_notification_header / WADAT | Goods issue date. goods_issue_date |
-- MAGIC | `customer_sic` | STRING | Codes and text | quality_notification_partner / SIC | Customer SIC code. Partner function value (IHPA) |
-- MAGIC | `kam` | STRING | Codes and text | quality_notification_partner / PARNR | Key account manager partner. Partner function value (IHPA) |
-- MAGIC | `is_closed` | BOOLEAN | KPI | quality_notification_task | true when the notification has tasks and every task has a completion date |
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
  is_closed BOOLEAN,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_defect')) > 0, 'Silver source quality_notification_defect for fact_quality_notification is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification') AS tgt
USING (
/* source:begin */
SELECT notification_id, notification_item_no, notification_primary_key, created_date, response_date, notification_status_code, notification_status, material_number, material_plant_code, plant_code, notification_type_code, ref_notification_type_code, defect_key, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, created_by, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, reference_notification_id, sales_order_id, sales_order_line_number, purchase_order_number, batch_lot_number, distribution_channel_code, void_code_group, void_code, notification_type, external_defect_qty, internal_defect_qty, unit_of_measure, complaint_qty, notification_count, request_date, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic, kam, is_closed, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_quality_notification: One row per notification item (notification_id + notification_item_no)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): notification_item_no, notification_primary_key, created_date, notification_status_code, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, sales_order_id, notification_type, internal_defect_qty, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic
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
),
tk AS (
  SELECT notification_number AS _tk_no, COUNT(*) AS _tk_n, SUM(CASE WHEN completed_on_date IS NOT NULL THEN 1 ELSE 0 END) AS _tk_done
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_task') WHERE COALESCE(is_deleted, false) = false GROUP BY notification_number
)
SELECT base.*,
  NULL AS notification_item_no,
  NULL AS notification_primary_key,
  NULL AS created_date,
  NULL AS notification_status_code,
  CASE WHEN COALESCE(tk._tk_n, 0) > 0 AND tk._tk_n = tk._tk_done THEN 1 ELSE 0 END AS is_closed,
  CASE WHEN COALESCE(tk._tk_n, 0) > 0 AND tk._tk_n = tk._tk_done THEN 'Closed' ELSE 'Open' END AS notification_status,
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
  CASE WHEN ROW_NUMBER() OVER (PARTITION BY base.notification_id ORDER BY base.defect_key) = 1 THEN 1 ELSE 0 END AS notification_count,
  NULL AS ordered_quantity,
  NULL AS defect_loc_ref,
  NULL AS goods_issue_date,
  NULL AS customer_sic
FROM base
LEFT JOIN tk ON tk._tk_no = base.notification_id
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
    CAST(s.kam AS STRING) AS kam,
    CAST(s.is_closed AS BOOLEAN) AS is_closed
  FROM dedup s
  

)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(notification_id AS STRING), '~'), COALESCE(CAST(notification_item_no AS STRING), '~'), COALESCE(CAST(created_date AS STRING), '~'), COALESCE(CAST(response_date AS STRING), '~'), COALESCE(CAST(notification_status_code AS STRING), '~'), COALESCE(CAST(notification_status AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(material_plant_code AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(notification_type_code AS STRING), '~'), COALESCE(CAST(ref_notification_type_code AS STRING), '~'), COALESCE(CAST(defect_key AS STRING), '~'), COALESCE(CAST(cause_key AS STRING), '~'), COALESCE(CAST(cause_line_number AS STRING), '~'), COALESCE(CAST(defect_location_group_cd AS STRING), '~'), COALESCE(CAST(defect_location_cd AS STRING), '~'), COALESCE(CAST(defect_location_name AS STRING), '~'), COALESCE(CAST(dept_responsible_parnr AS STRING), '~'), COALESCE(CAST(op_div AS STRING), '~'), COALESCE(CAST(score_card AS STRING), '~'), COALESCE(CAST(op_div_region AS STRING), '~'), COALESCE(CAST(coordinator_parnr AS STRING), '~'), COALESCE(CAST(created_by AS STRING), '~'), COALESCE(CAST(vendor_id AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(sold_to_customer_id AS STRING), '~'), COALESCE(CAST(ship_to_customer_id AS STRING), '~'), COALESCE(CAST(reference_notification_id AS STRING), '~'), COALESCE(CAST(sales_order_id AS STRING), '~'), COALESCE(CAST(sales_order_line_number AS STRING), '~'), COALESCE(CAST(purchase_order_number AS STRING), '~'), COALESCE(CAST(batch_lot_number AS STRING), '~'), COALESCE(CAST(distribution_channel_code AS STRING), '~'), COALESCE(CAST(void_code_group AS STRING), '~'), COALESCE(CAST(void_code AS STRING), '~'), COALESCE(CAST(notification_type AS STRING), '~'), COALESCE(CAST(external_defect_qty AS STRING), '~'), COALESCE(CAST(internal_defect_qty AS STRING), '~'), COALESCE(CAST(unit_of_measure AS STRING), '~'), COALESCE(CAST(complaint_qty AS STRING), '~'), COALESCE(CAST(notification_count AS STRING), '~'), COALESCE(CAST(request_date AS STRING), '~'), COALESCE(CAST(ordered_quantity AS STRING), '~'), COALESCE(CAST(defect_loc_ref AS STRING), '~'), COALESCE(CAST(goods_issue_date AS STRING), '~'), COALESCE(CAST(customer_sic AS STRING), '~'), COALESCE(CAST(kam AS STRING), '~'), COALESCE(CAST(is_closed AS STRING), '~')), 256) AS row_hash,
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
ON tgt.notification_id <=> src.notification_id AND tgt.notification_item_no <=> src.notification_item_no AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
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
    tgt.is_closed = src.is_closed,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (notification_id, notification_item_no, notification_primary_key, created_date, response_date, notification_status_code, notification_status, material_number, material_plant_code, plant_code, notification_type_code, ref_notification_type_code, defect_key, cause_key, cause_line_number, defect_location_group_cd, defect_location_cd, defect_location_name, dept_responsible_parnr, op_div, score_card, op_div_region, coordinator_parnr, created_by, vendor_id, vendor_key, sold_to_customer_id, ship_to_customer_id, reference_notification_id, sales_order_id, sales_order_line_number, purchase_order_number, batch_lot_number, distribution_channel_code, void_code_group, void_code, notification_type, external_defect_qty, internal_defect_qty, unit_of_measure, complaint_qty, notification_count, request_date, ordered_quantity, defect_loc_ref, goods_issue_date, customer_sic, kam, is_closed, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.notification_id, src.notification_item_no, src.notification_primary_key, src.created_date, src.response_date, src.notification_status_code, src.notification_status, src.material_number, src.material_plant_code, src.plant_code, src.notification_type_code, src.ref_notification_type_code, src.defect_key, src.cause_key, src.cause_line_number, src.defect_location_group_cd, src.defect_location_cd, src.defect_location_name, src.dept_responsible_parnr, src.op_div, src.score_card, src.op_div_region, src.coordinator_parnr, src.created_by, src.vendor_id, src.vendor_key, src.sold_to_customer_id, src.ship_to_customer_id, src.reference_notification_id, src.sales_order_id, src.sales_order_line_number, src.purchase_order_number, src.batch_lot_number, src.distribution_channel_code, src.void_code_group, src.void_code, src.notification_type, src.external_defect_qty, src.internal_defect_qty, src.unit_of_measure, src.complaint_qty, src.notification_count, src.request_date, src.ordered_quantity, src.defect_loc_ref, src.goods_issue_date, src.customer_sic, src.kam, src.is_closed, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_quality_notification' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification')
