-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_vendor
-- MAGIC **Who we buy from**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_vendor`: Who we buy from |
-- MAGIC | Object type | Dimension, SCD Type 2 |
-- MAGIC | Grain | One row per vendor (vendor_code) |
-- MAGIC | Surrogate key | `vendor_key` BIGINT. A new key is given to EVERY version of a vendor (MAX(key) + ROW_NUMBER()); an unchanged row keeps its key. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `vendor_code` + `src_client` |
-- MAGIC | Readable primary key | vendor_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 13 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `vendor_master` (LFA1): Vendor general data<br>`vendor_status_list` (manual list (confirm)): Supplier status and probation date |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_supplier_invoice`, `fact_inspection_lot`, `fact_ap_payment`, `fact_material_movement` |
-- MAGIC | SCD type | Type 2 (full history): when the row hash changes, the current row is closed (is_current = false, effective_to_timestamp = load time) and a NEW row with a NEW surrogate key is inserted (is_current = true). |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 2 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 2 (full history: close old row, insert new row, new surrogate key); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 5 facts). |
-- MAGIC | KPIs served | 1 PR-to-PO cycle time (slicer)<br>2 Spend under contract (slicer)<br>3 Maverick spend (slicer)<br>4 Purchase price variance (slicer)<br>5 On-time delivery (slicer)<br>6 On-time in-full (slicer)<br>7 Supplier lead time (slicer)<br>8 Average days late (slicer)<br>9 Supplier PPM (slicer)<br>10 Supplier defect rate (slicer)<br>11 Quality issue closure rate (slicer)<br>12 Average response time (slicer)<br>13 Delivery score (slicer)<br>14 Quality score (slicer)<br>15 Total supplier score (slicer)<br>16 Suppliers on probation (slicer)<br>21 First-pass match rate (slicer)<br>22 Three-way match rate (slicer)<br>23 On-time payment rate (slicer)<br>24 Early-payment discount capture (slicer)<br>26 End-to-end P2P cycle time (slicer)<br>28 Spend under management (slicer)<br>29 Total notifications (slicer)<br>33 Total spend (slicer)<br>34 Top-10 supplier share (slicer)<br>35 Open GR/IR balance (slicer)<br>36 Open invoice balance (slicer)<br>37 PO aging (slicer)<br>38 Overdue deliveries (slicer)<br>42 PO approval cycle time (slicer)<br>43 Foreign-currency spend share (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | vendor_status, probation_start_date, is_scorecard_vendor |
-- MAGIC | History columns | `effective_from_timestamp`, `effective_to_timestamp` (9999-12-31 while current), `is_current`. The first version of a key starts at 1900-01-01 so old documents still find it. Later versions start at the load time of the change |
-- MAGIC | How facts find the version | Point-in-time: the fact picks the version whose effective range contains the fact's own date (posting, invoice or creation date). Snapshot facts use the load date |
-- MAGIC | Modelling note | Conformed dimension: shared by the order, invoice, payment and quality facts. |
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
-- MAGIC | `vendor_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Stable: never reassigned |
-- MAGIC | `vendor_primary_key` | STRING | BK | calculated / LIFNR | Natural key as text (vendor_code) |
-- MAGIC | `vendor_code` | STRING | BK | vendor_master (LFA1) / LFA1.LIFNR | Vendor number |
-- MAGIC | `vendor_name` | STRING |  | vendor_master (LFA1) / LFA1.NAME1 | Vendor name |
-- MAGIC | `vendor_name2` | STRING |  | vendor_master (LFA1) / LFA1.NAME2 | Second name line |
-- MAGIC | `country_code` | STRING |  | vendor_master (LFA1) / LFA1.LAND1 | Country |
-- MAGIC | `region` | STRING |  | vendor_master (LFA1) / LFA1.REGIO | Region or state |
-- MAGIC | `city` | STRING |  | vendor_master (LFA1) / LFA1.ORT01 | City |
-- MAGIC | `account_group` | STRING |  | vendor_master (LFA1) / LFA1.KTOKK | Vendor account group |
-- MAGIC | `tax_number_1` | STRING |  | vendor_master (LFA1) / LFA1.STCD1 | Tax number 1 |
-- MAGIC | `customer_number` | STRING |  | vendor_master (LFA1) / LFA1.KRAUS (silver: credit_info_number) | Credit information number, used as customer number (confirm) |
-- MAGIC | `is_blocked` | BOOLEAN |  | vendor_master (LFA1) / LFA1.SPERR | TRUE when the vendor has a central posting block |
-- MAGIC | `certification_valid_date` | DATE |  | vendor_master (LFA1) / (confirm) | Date the vendor certification is valid to |
-- MAGIC | `vendor_status` | STRING |  | vendor_status_list (manual) | Supplier status: Approved, Probation or Disqualified |
-- MAGIC | `probation_start_date` | DATE |  | vendor_status_list (manual) | Date the vendor was put on probation |
-- MAGIC | `is_scorecard_vendor` | STRING |  | vendor_status_list (manual) | Y when the vendor is on the supplier scorecard (Business Type = Scorecard Yes) |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') (
  vendor_key BIGINT,
  vendor_primary_key STRING,
  vendor_code STRING,
  vendor_name STRING,
  vendor_name2 STRING,
  country_code STRING,
  region STRING,
  city STRING,
  account_group STRING,
  tax_number_1 STRING,
  customer_number STRING,
  is_blocked BOOLEAN,
  is_deleted BOOLEAN,
  certification_valid_date DATE,
  vendor_status STRING,
  probation_start_date DATE,
  is_scorecard_vendor STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  effective_from_timestamp TIMESTAMP,
  effective_to_timestamp TIMESTAMP,
  is_current BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') (vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, effective_from_timestamp, effective_to_timestamp, is_current)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS vendor_key, '-1' AS vendor_primary_key, '-1' AS vendor_code, 'Unknown' AS vendor_name, 'Unknown' AS vendor_name2, 'Unknown' AS country_code, 'Unknown' AS region, 'Unknown' AS city, 'Unknown' AS account_group, 'Unknown' AS tax_number_1, 'Unknown' AS customer_number, CAST(NULL AS BOOLEAN) AS is_blocked, false AS is_deleted, CAST(NULL AS DATE) AS certification_valid_date, 'Unknown' AS vendor_status, CAST(NULL AS DATE) AS probation_start_date, 'Unknown' AS is_scorecard_vendor, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current UNION ALL SELECT CAST(-2 AS BIGINT) AS vendor_key, '-2' AS vendor_primary_key, '-2' AS vendor_code, 'Not applicable' AS vendor_name, 'Not applicable' AS vendor_name2, 'Not applicable' AS country_code, 'Not applicable' AS region, 'Not applicable' AS city, 'Not applicable' AS account_group, 'Not applicable' AS tax_number_1, 'Not applicable' AS customer_number, CAST(NULL AS BOOLEAN) AS is_blocked, false AS is_deleted, CAST(NULL AS DATE) AS certification_valid_date, 'Not applicable' AS vendor_status, CAST(NULL AS DATE) AS probation_start_date, 'Not applicable' AS is_scorecard_vendor, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') t WHERE t.vendor_key = u.vendor_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_master')) > 0, 'Silver source vendor_master for dim_vendor is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- SCD Type 2 MERGE. The source is the source query twice:
--   pass 1 (_close_pass = true)  every source row: used to CLOSE the current version when its hash changed, and to INSERT a brand-new key
--   pass 2 (_close_pass = false) only source rows whose hash differs from the current version: used to INSERT the new version (they can never match, so they always insert)
MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') AS tgt
USING (
  WITH staged AS (
/* source:begin */
SELECT vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, effective_from_timestamp, effective_to_timestamp, is_current
FROM (
WITH stg AS (
-- dim_vendor: One row per vendor (vendor_code)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): vendor_status, probation_start_date, is_scorecard_vendor
WITH base AS (
  SELECT
    b.vendor_code AS vendor_code,
    b.vendor_name AS vendor_name,
    b.vendor_name2 AS vendor_name2,
    b.country_code AS country_code,
    b.region AS region,
    b.city AS city,
    b.account_group AS account_group,
    b.tax_number_1 AS tax_number_1,
    b.credit_info_number AS customer_number,
    b.is_blocked AS is_blocked,
    b.certification_valid_date AS certification_valid_date
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_master') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', vendor_code) AS vendor_primary_key,
  NULL AS vendor_status,
  NULL AS probation_start_date,
  NULL AS is_scorecard_vendor
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.vendor_code ORDER BY stg.vendor_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.vendor_primary_key AS STRING) AS vendor_primary_key,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.vendor_name AS STRING) AS vendor_name,
    CAST(s.vendor_name2 AS STRING) AS vendor_name2,
    CAST(s.country_code AS STRING) AS country_code,
    CAST(s.region AS STRING) AS region,
    CAST(s.city AS STRING) AS city,
    CAST(s.account_group AS STRING) AS account_group,
    CAST(s.tax_number_1 AS STRING) AS tax_number_1,
    CAST(s.customer_number AS STRING) AS customer_number,
    CAST(s.is_blocked AS BOOLEAN) AS is_blocked,
    CAST(s.certification_valid_date AS DATE) AS certification_valid_date,
    CAST(s.vendor_status AS STRING) AS vendor_status,
    CAST(s.probation_start_date AS DATE) AS probation_start_date,
    CAST(s.is_scorecard_vendor AS STRING) AS is_scorecard_vendor
  FROM dedup s
)
,
hashed AS (
  SELECT final.*,
    sha2(concat_ws('||', COALESCE(CAST(vendor_name AS STRING), '~'), COALESCE(CAST(vendor_name2 AS STRING), '~'), COALESCE(CAST(country_code AS STRING), '~'), COALESCE(CAST(region AS STRING), '~'), COALESCE(CAST(city AS STRING), '~'), COALESCE(CAST(account_group AS STRING), '~'), COALESCE(CAST(tax_number_1 AS STRING), '~'), COALESCE(CAST(customer_number AS STRING), '~'), COALESCE(CAST(is_blocked AS STRING), '~'), COALESCE(CAST(certification_valid_date AS STRING), '~'), COALESCE(CAST(vendor_status AS STRING), '~'), COALESCE(CAST(probation_start_date AS STRING), '~'), COALESCE(CAST(is_scorecard_vendor AS STRING), '~')), 256) AS row_hash
  FROM final
),
keyed AS (
  -- SCD Type 2 key rule: an unchanged row keeps its current surrogate key; a new or changed row gets MAX(key) + ROW_NUMBER() (a new key for every version)
  SELECT h.*,
    CAST(CASE WHEN e.vendor_key IS NOT NULL AND e.row_hash = h.row_hash THEN e.vendor_key
              ELSE (SELECT COALESCE(MAX(vendor_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor')) + ROW_NUMBER() OVER (PARTITION BY (e.vendor_key IS NOT NULL AND e.row_hash = h.row_hash) ORDER BY h.vendor_code) END AS BIGINT) AS vendor_key,
    CASE WHEN e.vendor_key IS NULL THEN TIMESTAMP'1900-01-01 00:00:00' ELSE current_timestamp() END AS effective_from_timestamp
  FROM hashed h
  LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') e ON e.vendor_code <=> h.vendor_code AND e.is_current AND e.vendor_key > 0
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
  JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') c ON c.vendor_code <=> s.vendor_code AND c.src_client <=> s.src_client AND c.is_current AND c.vendor_key > 0 AND c.row_hash <> s.row_hash
) AS src
ON tgt.vendor_code <=> src.vendor_code AND tgt.src_client <=> src.src_client AND tgt.is_current AND src._close_pass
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
WHEN NOT MATCHED THEN INSERT (vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, effective_from_timestamp, effective_to_timestamp, is_current)
  VALUES (src.vendor_key, src.vendor_primary_key, src.vendor_code, src.vendor_name, src.vendor_name2, src.country_code, src.region, src.city, src.account_group, src.tax_number_1, src.customer_number, src.is_blocked, src.is_deleted, src.certification_valid_date, src.vendor_status, src.probation_start_date, src.is_scorecard_vendor, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.effective_from_timestamp, src.effective_to_timestamp, src.is_current)
-- NOT MATCHED BY SOURCE: the current row is no longer in Silver -> soft delete (history rows are never touched, unknown members -1/-2 are skipped)
WHEN NOT MATCHED BY SOURCE AND tgt.is_current AND NOT tgt.is_deleted AND tgt.vendor_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_vendor' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN vendor_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
       SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS history_versions
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor')

-- COMMAND ----------

-- SCD Type 2 guard: every business key must have exactly ONE current version
SELECT assert_true((SELECT COUNT(*) FROM (SELECT vendor_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE is_current AND vendor_key > 0 GROUP BY vendor_code HAVING COUNT(*) > 1)) = 0, 'dim_vendor: more than one current version for a key') AS one_current_version_per_key
