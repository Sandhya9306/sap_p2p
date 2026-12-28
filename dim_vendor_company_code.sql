-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_vendor_company_code
-- MAGIC **Vendor finance data per company code**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_vendor_company_code`: Vendor finance data per company code |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per vendor and company code |
-- MAGIC | Surrogate key | `vendor_company_code_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `vendor_code` + `company_code` + `src_client` |
-- MAGIC | Readable primary key | vendor_company_code_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 10 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `vendor_company` (LFB1): Reconciliation account, payment terms, payment methods and blocks per company code<br>`vendor_master` (LFA1): Vendor name<br>`company_code_master` (T001): Company name, country and currency |
-- MAGIC | Used by facts | `fact_supplier_invoice`, `fact_ap_payment` |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | Dimension at vendor x company-code grain (a bridge-like relationship dimension), SCD Type 1; carries payment terms and blocks. SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 2 facts). |
-- MAGIC | KPIs served | 3 Maverick spend (slicer)<br>21 First-pass match rate (slicer)<br>22 Three-way match rate (slicer)<br>23 On-time payment rate (slicer)<br>24 Early-payment discount capture (slicer)<br>25 Days payable outstanding (slicer)<br>27 Cash conversion cycle (slicer)<br>36 Open invoice balance (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | payment_methods, head_office_account |
-- MAGIC | Modelling note | Relationship dimension: one row per vendor and company code (payment terms, reconciliation account). |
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
-- MAGIC | `vendor_company_code_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key |
-- MAGIC | `vendor_company_code_primary_key` | STRING | BK | calculated / LIFNR : BUKRS | Natural key as text: vendor_code:company_code |
-- MAGIC | `vendor_code` | STRING | BK | vendor_company (LFB1) / LFB1.LIFNR | Vendor number |
-- MAGIC | `company_code` | STRING | BK | vendor_company (LFB1) / LFB1.BUKRS | Company code |
-- MAGIC | `vendor_name` | STRING |  | vendor_master (LFA1) / LFA1.NAME1 | Vendor name |
-- MAGIC | `company_name` | STRING |  | company_code_master (T001) / T001.BUTXT | Company name |
-- MAGIC | `company_country_code` | STRING |  | company_code_master (T001) / T001.LAND1 | Company country |
-- MAGIC | `company_currency_code` | STRING |  | company_code_master (T001) / T001.WAERS | Company currency |
-- MAGIC | `reconciliation_account` | STRING |  | vendor_company (LFB1) / LFB1.AKONT | Reconciliation (control) account in the general ledger |
-- MAGIC | `payment_terms` | STRING |  | vendor_company (LFB1) / LFB1.ZTERM | Payment terms key for the company code |
-- MAGIC | `payment_methods` | STRING |  | vendor_company (LFB1) / LFB1.ZWELS (confirm) | Payment methods |
-- MAGIC | `is_payment_blocked` | BOOLEAN |  | vendor_company (LFB1) / LFB1.ZAHLS (confirm) | TRUE when payment is blocked |
-- MAGIC | `is_posting_blocked` | BOOLEAN |  | vendor_company (LFB1) / LFB1.SPERR | TRUE when posting is blocked for the company code |
-- MAGIC | `head_office_account` | STRING |  | vendor_company (LFB1) / LFB1.LNRZB | Head office (alternative payee) account |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') (
  vendor_company_code_key BIGINT,
  vendor_company_code_primary_key STRING,
  vendor_code STRING,
  company_code STRING,
  vendor_name STRING,
  company_name STRING,
  company_country_code STRING,
  company_currency_code STRING,
  reconciliation_account STRING,
  payment_terms STRING,
  payment_methods STRING,
  is_payment_blocked BOOLEAN,
  is_posting_blocked BOOLEAN,
  is_deleted BOOLEAN,
  head_office_account STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') (vendor_company_code_key, vendor_company_code_primary_key, vendor_code, company_code, vendor_name, company_name, company_country_code, company_currency_code, reconciliation_account, payment_terms, payment_methods, is_payment_blocked, is_posting_blocked, is_deleted, head_office_account, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS vendor_company_code_key, '-1' AS vendor_company_code_primary_key, '-1' AS vendor_code, '-1' AS company_code, 'Unknown' AS vendor_name, 'Unknown' AS company_name, 'Unknown' AS company_country_code, 'Unknown' AS company_currency_code, 'Unknown' AS reconciliation_account, 'Unknown' AS payment_terms, 'Unknown' AS payment_methods, CAST(NULL AS BOOLEAN) AS is_payment_blocked, CAST(NULL AS BOOLEAN) AS is_posting_blocked, false AS is_deleted, 'Unknown' AS head_office_account, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client UNION ALL SELECT CAST(-2 AS BIGINT) AS vendor_company_code_key, '-2' AS vendor_company_code_primary_key, '-2' AS vendor_code, '-2' AS company_code, 'Not applicable' AS vendor_name, 'Not applicable' AS company_name, 'Not applicable' AS company_country_code, 'Not applicable' AS company_currency_code, 'Not applicable' AS reconciliation_account, 'Not applicable' AS payment_terms, 'Not applicable' AS payment_methods, CAST(NULL AS BOOLEAN) AS is_payment_blocked, CAST(NULL AS BOOLEAN) AS is_posting_blocked, false AS is_deleted, 'Not applicable' AS head_office_account, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') t WHERE t.vendor_company_code_key = u.vendor_company_code_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_company')) > 0, 'Silver source vendor_company for dim_vendor_company_code is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') AS tgt
USING (
/* source:begin */
SELECT vendor_company_code_key, vendor_company_code_primary_key, vendor_code, company_code, vendor_name, company_name, company_country_code, company_currency_code, reconciliation_account, payment_terms, payment_methods, is_payment_blocked, is_posting_blocked, is_deleted, head_office_account, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client
FROM (
WITH stg AS (
-- dim_vendor_company_code: One row per vendor and company code
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): payment_methods, head_office_account
WITH base AS (
  SELECT
    b.vendor_code AS vendor_code,
    b.company_code AS company_code,
    s1.vendor_name AS vendor_name,
    s2.company_name AS company_name,
    s2.company_country_code AS company_country_code,
    s2.company_currency_code AS company_currency_code,
    b.reconciliation_account AS reconciliation_account,
    b.payment_terms AS payment_terms,
    b.is_payment_blocked AS is_payment_blocked,
    b.is_payment_blocked AS is_posting_blocked
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_company') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, vendor_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_master') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.vendor_code = s1.vendor_code
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, company_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master') t) x WHERE x._rn = 1) s2 ON b.client = s2.client AND b.company_code = s2.company_code
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', vendor_code, company_code) AS vendor_company_code_primary_key,
  NULL AS payment_methods,
  NULL AS head_office_account
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.vendor_code, stg.company_code ORDER BY stg.vendor_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.vendor_company_code_key, (SELECT COALESCE(MAX(vendor_company_code_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code')) + ROW_NUMBER() OVER (PARTITION BY (e.vendor_company_code_key IS NULL) ORDER BY s.vendor_code, s.company_code)) AS BIGINT) AS vendor_company_code_key,
    CAST(s.vendor_company_code_primary_key AS STRING) AS vendor_company_code_primary_key,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.vendor_name AS STRING) AS vendor_name,
    CAST(s.company_name AS STRING) AS company_name,
    CAST(s.company_country_code AS STRING) AS company_country_code,
    CAST(s.company_currency_code AS STRING) AS company_currency_code,
    CAST(s.reconciliation_account AS STRING) AS reconciliation_account,
    CAST(s.payment_terms AS STRING) AS payment_terms,
    CAST(s.payment_methods AS STRING) AS payment_methods,
    CAST(s.is_payment_blocked AS BOOLEAN) AS is_payment_blocked,
    CAST(s.is_posting_blocked AS BOOLEAN) AS is_posting_blocked,
    CAST(s.head_office_account AS STRING) AS head_office_account
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') e ON e.vendor_code <=> s.vendor_code AND e.company_code <=> s.company_code AND e.vendor_company_code_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(vendor_name AS STRING), '~'), COALESCE(CAST(company_name AS STRING), '~'), COALESCE(CAST(company_country_code AS STRING), '~'), COALESCE(CAST(company_currency_code AS STRING), '~'), COALESCE(CAST(reconciliation_account AS STRING), '~'), COALESCE(CAST(payment_terms AS STRING), '~'), COALESCE(CAST(payment_methods AS STRING), '~'), COALESCE(CAST(is_payment_blocked AS STRING), '~'), COALESCE(CAST(is_posting_blocked AS STRING), '~'), COALESCE(CAST(head_office_account AS STRING), '~')), 256) AS row_hash,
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
ON tgt.vendor_code <=> src.vendor_code AND tgt.company_code <=> src.company_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.vendor_company_code_key = src.vendor_company_code_key,
    tgt.vendor_company_code_primary_key = src.vendor_company_code_primary_key,
    tgt.vendor_code = src.vendor_code,
    tgt.company_code = src.company_code,
    tgt.vendor_name = src.vendor_name,
    tgt.company_name = src.company_name,
    tgt.company_country_code = src.company_country_code,
    tgt.company_currency_code = src.company_currency_code,
    tgt.reconciliation_account = src.reconciliation_account,
    tgt.payment_terms = src.payment_terms,
    tgt.payment_methods = src.payment_methods,
    tgt.is_payment_blocked = src.is_payment_blocked,
    tgt.is_posting_blocked = src.is_posting_blocked,
    tgt.is_deleted = src.is_deleted,
    tgt.head_office_account = src.head_office_account,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (vendor_company_code_key, vendor_company_code_primary_key, vendor_code, company_code, vendor_name, company_name, company_country_code, company_currency_code, reconciliation_account, payment_terms, payment_methods, is_payment_blocked, is_posting_blocked, is_deleted, head_office_account, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
  VALUES (src.vendor_company_code_key, src.vendor_company_code_primary_key, src.vendor_code, src.company_code, src.vendor_name, src.company_name, src.company_country_code, src.company_currency_code, src.reconciliation_account, src.payment_terms, src.payment_methods, src.is_payment_blocked, src.is_posting_blocked, src.is_deleted, src.head_office_account, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.vendor_company_code_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_vendor_company_code' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN vendor_company_code_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code')
