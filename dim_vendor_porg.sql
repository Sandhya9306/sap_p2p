-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_vendor_porg
-- MAGIC **Vendor terms per purchasing organization**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_vendor_porg`: Vendor terms per purchasing organization |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per vendor and purchasing org |
-- MAGIC | Surrogate key | `vendor_porg_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `vendor_code` + `porg_code` + `src_client` |
-- MAGIC | Readable primary key | vendor_porg_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 18 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `vendor_purchasing_org` (LFM1): Currency, payment terms, incoterm, flags<br>`purchasing_org` (T024E): Purchasing organization name<br>`company_code_master` (T001): Company name, country, currency |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_supplier_invoice`, `fact_ap_payment` |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | Dimension at vendor x purchasing-organisation grain (relationship dimension), SCD Type 1; carries default terms and incoterms. SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 3 facts). |
-- MAGIC | KPIs served | 21 First-pass match rate (slicer)<br>22 Three-way match rate (slicer)<br>23 On-time payment rate (slicer)<br>24 Early-payment discount capture (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | reminder_days_1, reminder_days_2, reminder_days_3 |
-- MAGIC | Modelling note | Relationship dimension: one row per vendor and purchasing organisation (a vendor can sit in several). |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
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
-- MAGIC | NOT MATCHED BY SOURCE | row in the table, not in Silver | Soft delete: `is_deleted = true`, always; never a physical delete |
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
-- MAGIC | `vendor_porg_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Stable: never reassigned |
-- MAGIC | `vendor_porg_primary_key` | STRING | BK | calculated / LIFNR : EKORG | Natural key as text: vendor_code:porg_code |
-- MAGIC | `vendor_code` | STRING | BK | vendor_purchasing_org (LFM1) / LFM1.LIFNR | Vendor number |
-- MAGIC | `porg_code` | STRING | BK | vendor_purchasing_org (LFM1) / LFM1.EKORG | Purchasing organization |
-- MAGIC | `porg_description` | STRING |  | purchasing_org (T024E) / T024E.EKOTX | Purchasing organization name |
-- MAGIC | `company_code` | STRING |  | purchasing_org (T024E) / T024E.BUKRS | Company code of the purchasing org |
-- MAGIC | `company_name` | STRING |  | company_code_master (T001) / T001.BUTXT | Company name |
-- MAGIC | `company_country_code` | STRING |  | company_code_master (T001) / T001.LAND1 | Company country |
-- MAGIC | `company_currency_code` | STRING |  | company_code_master (T001) / T001.WAERS | Company currency |
-- MAGIC | `default_currency` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.WAERS | Order currency |
-- MAGIC | `default_payment_terms` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.ZTERM | Payment terms key |
-- MAGIC | `default_incoterm_code` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.INCO1 | Incoterm |
-- MAGIC | `default_incoterm_location` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.INCO2 | Incoterm location |
-- MAGIC | `default_gr_iv_flag` | BOOLEAN |  | vendor_purchasing_org (LFM1) / LFM1.WEBRE | GR-based invoice verification flag |
-- MAGIC | `default_ers_flag` | BOOLEAN |  | vendor_purchasing_org (LFM1) / LFM1.XERSY | Evaluated receipt settlement (ERS) flag |
-- MAGIC | `is_returns_vendor` | BOOLEAN |  | vendor_purchasing_org (LFM1) / LFM1.KZRET | TRUE for a returns vendor |
-- MAGIC | `default_shipping_conditions` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.VSBED | Shipping conditions |
-- MAGIC | `min_order_value` | DECIMAL(13,2) |  | vendor_purchasing_org (LFM1) / LFM1.MINBW | Minimum order value |
-- MAGIC | `default_pgrp` | STRING |  | vendor_purchasing_org (LFM1) / LFM1.EKGRP | Purchasing group |
-- MAGIC | `reminder_days_1` | INT |  | not loaded (NULL) / LFM1.MAHN1 | Reminder days 1 |
-- MAGIC | `reminder_days_2` | INT |  | not loaded (NULL) / LFM1.MAHN2 | Reminder days 2 |
-- MAGIC | `reminder_days_3` | INT |  | not loaded (NULL) / LFM1.MAHN3 | Reminder days 3 |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') (
  vendor_porg_key BIGINT,
  vendor_porg_primary_key STRING,
  vendor_code STRING,
  porg_code STRING,
  porg_description STRING,
  company_code STRING,
  company_name STRING,
  company_country_code STRING,
  company_currency_code STRING,
  default_currency STRING,
  default_payment_terms STRING,
  default_incoterm_code STRING,
  default_incoterm_location STRING,
  default_gr_iv_flag BOOLEAN,
  default_ers_flag BOOLEAN,
  is_returns_vendor BOOLEAN,
  default_shipping_conditions STRING,
  min_order_value DECIMAL(13,2),
  default_pgrp STRING,
  reminder_days_1 INT,
  reminder_days_2 INT,
  reminder_days_3 INT,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') (vendor_porg_key, vendor_porg_primary_key, vendor_code, porg_code, porg_description, company_code, company_name, company_country_code, company_currency_code, default_currency, default_payment_terms, default_incoterm_code, default_incoterm_location, default_gr_iv_flag, default_ers_flag, is_returns_vendor, default_shipping_conditions, min_order_value, default_pgrp, reminder_days_1, reminder_days_2, reminder_days_3, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS vendor_porg_key, '-1' AS vendor_porg_primary_key, '-1' AS vendor_code, '-1' AS porg_code, 'Unknown' AS porg_description, 'Unknown' AS company_code, 'Unknown' AS company_name, 'Unknown' AS company_country_code, 'Unknown' AS company_currency_code, 'Unknown' AS default_currency, 'Unknown' AS default_payment_terms, 'Unknown' AS default_incoterm_code, 'Unknown' AS default_incoterm_location, CAST(NULL AS BOOLEAN) AS default_gr_iv_flag, CAST(NULL AS BOOLEAN) AS default_ers_flag, CAST(NULL AS BOOLEAN) AS is_returns_vendor, 'Unknown' AS default_shipping_conditions, CAST(NULL AS DECIMAL(13,2)) AS min_order_value, 'Unknown' AS default_pgrp, CAST(NULL AS INT) AS reminder_days_1, CAST(NULL AS INT) AS reminder_days_2, CAST(NULL AS INT) AS reminder_days_3, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS vendor_porg_key, '-2' AS vendor_porg_primary_key, '-2' AS vendor_code, '-2' AS porg_code, 'Not applicable' AS porg_description, 'Not applicable' AS company_code, 'Not applicable' AS company_name, 'Not applicable' AS company_country_code, 'Not applicable' AS company_currency_code, 'Not applicable' AS default_currency, 'Not applicable' AS default_payment_terms, 'Not applicable' AS default_incoterm_code, 'Not applicable' AS default_incoterm_location, CAST(NULL AS BOOLEAN) AS default_gr_iv_flag, CAST(NULL AS BOOLEAN) AS default_ers_flag, CAST(NULL AS BOOLEAN) AS is_returns_vendor, 'Not applicable' AS default_shipping_conditions, CAST(NULL AS DECIMAL(13,2)) AS min_order_value, 'Not applicable' AS default_pgrp, CAST(NULL AS INT) AS reminder_days_1, CAST(NULL AS INT) AS reminder_days_2, CAST(NULL AS INT) AS reminder_days_3, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') t WHERE t.vendor_porg_key = u.vendor_porg_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_purchasing_org')) > 0, 'Silver source vendor_purchasing_org for dim_vendor_porg is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') AS tgt
USING (
/* source:begin */
SELECT vendor_porg_key, vendor_porg_primary_key, vendor_code, porg_code, porg_description, company_code, company_name, company_country_code, company_currency_code, default_currency, default_payment_terms, default_incoterm_code, default_incoterm_location, default_gr_iv_flag, default_ers_flag, is_returns_vendor, default_shipping_conditions, min_order_value, default_pgrp, reminder_days_1, reminder_days_2, reminder_days_3, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_vendor_porg: One row per vendor and purchasing org
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): reminder_days_1, reminder_days_2, reminder_days_3
WITH base AS (
  SELECT
    b.vendor_code AS vendor_code,
    b.porg_code AS porg_code,
    s1.porg_description AS porg_description,
    s1.company_code AS company_code,
    s2.company_name AS company_name,
    s2.company_country_code AS company_country_code,
    s2.company_currency_code AS company_currency_code,
    b.default_currency AS default_currency,
    b.default_payment_terms AS default_payment_terms,
    b.default_incoterm_code AS default_incoterm_code,
    b.default_incoterm_location AS default_incoterm_location,
    b.default_gr_iv_flag AS default_gr_iv_flag,
    b.default_ers_flag AS default_ers_flag,
    b.is_returns_vendor AS is_returns_vendor,
    b.default_shipping_conditions AS default_shipping_conditions,
    b.min_order_value AS min_order_value,
    b.default_pgrp AS default_pgrp
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_purchasing_org') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, porg_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchasing_org') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.porg_code = s1.porg_code
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master') t) x WHERE x._rn = 1) s2 ON b.client = s2.client
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', vendor_code, porg_code) AS vendor_porg_primary_key,
  NULL AS reminder_days_1,
  NULL AS reminder_days_2,
  NULL AS reminder_days_3
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.vendor_code, stg.porg_code ORDER BY stg.vendor_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.vendor_porg_key, (SELECT COALESCE(MAX(vendor_porg_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg')) + ROW_NUMBER() OVER (PARTITION BY (e.vendor_porg_key IS NULL) ORDER BY s.vendor_code, s.porg_code)) AS BIGINT) AS vendor_porg_key,
    CAST(s.vendor_porg_primary_key AS STRING) AS vendor_porg_primary_key,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.porg_code AS STRING) AS porg_code,
    CAST(s.porg_description AS STRING) AS porg_description,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.company_name AS STRING) AS company_name,
    CAST(s.company_country_code AS STRING) AS company_country_code,
    CAST(s.company_currency_code AS STRING) AS company_currency_code,
    CAST(s.default_currency AS STRING) AS default_currency,
    CAST(s.default_payment_terms AS STRING) AS default_payment_terms,
    CAST(s.default_incoterm_code AS STRING) AS default_incoterm_code,
    CAST(s.default_incoterm_location AS STRING) AS default_incoterm_location,
    CAST(s.default_gr_iv_flag AS BOOLEAN) AS default_gr_iv_flag,
    CAST(s.default_ers_flag AS BOOLEAN) AS default_ers_flag,
    CAST(s.is_returns_vendor AS BOOLEAN) AS is_returns_vendor,
    CAST(s.default_shipping_conditions AS STRING) AS default_shipping_conditions,
    CAST(s.min_order_value AS DECIMAL(13,2)) AS min_order_value,
    CAST(s.default_pgrp AS STRING) AS default_pgrp,
    CAST(s.reminder_days_1 AS INT) AS reminder_days_1,
    CAST(s.reminder_days_2 AS INT) AS reminder_days_2,
    CAST(s.reminder_days_3 AS INT) AS reminder_days_3
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') e ON e.vendor_code <=> s.vendor_code AND e.porg_code <=> s.porg_code AND e.vendor_porg_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(porg_description AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(company_name AS STRING), '~'), COALESCE(CAST(company_country_code AS STRING), '~'), COALESCE(CAST(company_currency_code AS STRING), '~'), COALESCE(CAST(default_currency AS STRING), '~'), COALESCE(CAST(default_payment_terms AS STRING), '~'), COALESCE(CAST(default_incoterm_code AS STRING), '~'), COALESCE(CAST(default_incoterm_location AS STRING), '~'), COALESCE(CAST(default_gr_iv_flag AS STRING), '~'), COALESCE(CAST(default_ers_flag AS STRING), '~'), COALESCE(CAST(is_returns_vendor AS STRING), '~'), COALESCE(CAST(default_shipping_conditions AS STRING), '~'), COALESCE(CAST(min_order_value AS STRING), '~'), COALESCE(CAST(default_pgrp AS STRING), '~'), COALESCE(CAST(reminder_days_1 AS STRING), '~'), COALESCE(CAST(reminder_days_2 AS STRING), '~'), COALESCE(CAST(reminder_days_3 AS STRING), '~')), 256) AS row_hash,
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
ON tgt.vendor_code <=> src.vendor_code AND tgt.porg_code <=> src.porg_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.vendor_porg_key = src.vendor_porg_key,
    tgt.vendor_porg_primary_key = src.vendor_porg_primary_key,
    tgt.vendor_code = src.vendor_code,
    tgt.porg_code = src.porg_code,
    tgt.porg_description = src.porg_description,
    tgt.company_code = src.company_code,
    tgt.company_name = src.company_name,
    tgt.company_country_code = src.company_country_code,
    tgt.company_currency_code = src.company_currency_code,
    tgt.default_currency = src.default_currency,
    tgt.default_payment_terms = src.default_payment_terms,
    tgt.default_incoterm_code = src.default_incoterm_code,
    tgt.default_incoterm_location = src.default_incoterm_location,
    tgt.default_gr_iv_flag = src.default_gr_iv_flag,
    tgt.default_ers_flag = src.default_ers_flag,
    tgt.is_returns_vendor = src.is_returns_vendor,
    tgt.default_shipping_conditions = src.default_shipping_conditions,
    tgt.min_order_value = src.min_order_value,
    tgt.default_pgrp = src.default_pgrp,
    tgt.reminder_days_1 = src.reminder_days_1,
    tgt.reminder_days_2 = src.reminder_days_2,
    tgt.reminder_days_3 = src.reminder_days_3,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (vendor_porg_key, vendor_porg_primary_key, vendor_code, porg_code, porg_description, company_code, company_name, company_country_code, company_currency_code, default_currency, default_payment_terms, default_incoterm_code, default_incoterm_location, default_gr_iv_flag, default_ers_flag, is_returns_vendor, default_shipping_conditions, min_order_value, default_pgrp, reminder_days_1, reminder_days_2, reminder_days_3, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.vendor_porg_key, src.vendor_porg_primary_key, src.vendor_code, src.porg_code, src.porg_description, src.company_code, src.company_name, src.company_country_code, src.company_currency_code, src.default_currency, src.default_payment_terms, src.default_incoterm_code, src.default_incoterm_location, src.default_gr_iv_flag, src.default_ers_flag, src.is_returns_vendor, src.default_shipping_conditions, src.min_order_value, src.default_pgrp, src.reminder_days_1, src.reminder_days_2, src.reminder_days_3, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.vendor_porg_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_vendor_porg' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN vendor_porg_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg')
