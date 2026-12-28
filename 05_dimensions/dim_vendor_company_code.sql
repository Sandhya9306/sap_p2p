-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_vendor_company_code
-- MAGIC **Vendor finance data per company code**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per vendor and company code |
-- MAGIC | Match key | vendor_code, company_code + src_client |
-- MAGIC | Surrogate key | vendor_company_code_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 10 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | vendor_company, vendor_master, company_code_master |
-- MAGIC | Columns still NULL (rule to confirm) | payment_methods, head_office_account |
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

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor_company_code') (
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

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor_company_code')
SELECT vendor_company_code_key, vendor_company_code_primary_key, vendor_code, company_code, vendor_name, company_name, company_country_code, company_currency_code, reconciliation_account, payment_terms, payment_methods, is_payment_blocked, is_posting_blocked, is_deleted, head_office_account, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client
FROM (
WITH stg AS (
-- dim_vendor_company_code: One row per vendor and company code
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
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

-- COMMAND ----------

-- Safety stop: never merge an empty source (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor_company_code')) > 0, 'Source for dim_vendor_company_code is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor_company_code') AS src
ON tgt.vendor_code <=> src.vendor_code AND tgt.company_code <=> src.company_code AND tgt.src_client <=> src.src_client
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
WHEN NOT MATCHED THEN INSERT (vendor_company_code_key, vendor_company_code_primary_key, vendor_code, company_code, vendor_name, company_name, company_country_code, company_currency_code, reconciliation_account, payment_terms, payment_methods, is_payment_blocked, is_posting_blocked, is_deleted, head_office_account, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
  VALUES (src.vendor_company_code_key, src.vendor_company_code_primary_key, src.vendor_code, src.company_code, src.vendor_name, src.company_name, src.company_country_code, src.company_currency_code, src.reconciliation_account, src.payment_terms, src.payment_methods, src.is_payment_blocked, src.is_posting_blocked, src.is_deleted, src.head_office_account, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.vendor_company_code_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_vendor_company_code' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN vendor_company_code_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code')
