-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_ap_payment
-- MAGIC **Supplier open and cleared items: payments, discounts and balances**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per supplier item in accounts payable (BSIK open or BSAK cleared: company code + document + fiscal year + line) |
-- MAGIC | Match key | ap_item_primary_key + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 51 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | vendor_open_items, vendor_cleared_items, payment_terms, fact_supplier_invoice (invoice link), dim_exchange_rates (currency conversion) |
-- MAGIC | Columns still NULL (rule to confirm) | invoice_document_number, porg_code, amount_local, discount_percent, discount_available, ap_item_count, is_credit_memo, local_currency_code, group_currency_code, exchange_rate_to_group, open_amount_doc_currency, open_age_days, aging_bucket_key, due_date, discount_due_date |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment') (
  ap_item_primary_key STRING,
  document_number STRING,
  fiscal_year STRING,
  line_item STRING,
  vendor_key BIGINT,
  vendor_company_code_key BIGINT,
  porg_key BIGINT,
  invoice_document_number STRING,
  posting_date_key INT,
  due_date_key INT,
  clearing_date_key INT,
  posting_date DATE,
  document_date DATE,
  baseline_date DATE,
  due_date DATE,
  discount_due_date DATE,
  clearing_date DATE,
  vendor_code STRING,
  company_code STRING,
  porg_code STRING,
  currency_code STRING,
  payment_term_code STRING,
  payment_method STRING,
  payment_block STRING,
  clearing_document_number STRING,
  document_type STRING,
  amount_doc_currency DECIMAL(15,2),
  amount_local DECIMAL(15,2),
  discount_percent DECIMAL(5,3),
  discount_available DECIMAL(15,2),
  discount_taken DECIMAL(15,2),
  discount_lost DECIMAL(15,2),
  open_amount_local DECIMAL(15,2),
  days_to_pay INT,
  days_paid_late INT,
  days_overdue INT,
  ap_item_count INT,
  is_cleared BOOLEAN,
  is_paid_on_time BOOLEAN,
  is_overdue_open BOOLEAN,
  is_discount_captured BOOLEAN,
  is_credit_memo BOOLEAN,
  company_code_key BIGINT,
  local_currency_code STRING,
  group_currency_code STRING,
  exchange_rate_to_group DECIMAL(18,6),
  amount_company_currency DECIMAL(15,2),
  open_amount_company_currency DECIMAL(15,2),
  open_amount_doc_currency DECIMAL(18,2),
  open_age_days INT,
  aging_bucket_key BIGINT,
  is_foreign_currency BOOLEAN,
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_ap_payment') (
  ap_item_primary_key STRING,
  document_number STRING,
  fiscal_year STRING,
  line_item STRING,
  vendor_key BIGINT,
  vendor_company_code_key BIGINT,
  porg_key BIGINT,
  invoice_document_number STRING,
  posting_date_key INT,
  due_date_key INT,
  clearing_date_key INT,
  posting_date DATE,
  document_date DATE,
  baseline_date DATE,
  due_date DATE,
  discount_due_date DATE,
  clearing_date DATE,
  vendor_code STRING,
  company_code STRING,
  porg_code STRING,
  currency_code STRING,
  payment_term_code STRING,
  payment_method STRING,
  payment_block STRING,
  clearing_document_number STRING,
  document_type STRING,
  amount_doc_currency DECIMAL(15,2),
  amount_local DECIMAL(15,2),
  discount_percent DECIMAL(5,3),
  discount_available DECIMAL(15,2),
  discount_taken DECIMAL(15,2),
  discount_lost DECIMAL(15,2),
  open_amount_local DECIMAL(15,2),
  days_to_pay INT,
  days_paid_late INT,
  days_overdue INT,
  ap_item_count INT,
  is_cleared BOOLEAN,
  is_paid_on_time BOOLEAN,
  is_overdue_open BOOLEAN,
  is_discount_captured BOOLEAN,
  is_credit_memo BOOLEAN,
  company_code_key BIGINT,
  local_currency_code STRING,
  group_currency_code STRING,
  exchange_rate_to_group DECIMAL(18,6),
  amount_company_currency DECIMAL(15,2),
  open_amount_company_currency DECIMAL(15,2),
  open_amount_doc_currency DECIMAL(18,2),
  open_age_days INT,
  aging_bucket_key BIGINT,
  is_foreign_currency BOOLEAN,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_ap_payment')
SELECT ap_item_primary_key, document_number, fiscal_year, line_item, vendor_key, vendor_company_code_key, porg_key, invoice_document_number, posting_date_key, due_date_key, clearing_date_key, posting_date, document_date, baseline_date, due_date, discount_due_date, clearing_date, vendor_code, company_code, porg_code, currency_code, payment_term_code, payment_method, payment_block, clearing_document_number, document_type, amount_doc_currency, amount_local, discount_percent, discount_available, discount_taken, discount_lost, open_amount_local, days_to_pay, days_paid_late, days_overdue, ap_item_count, is_cleared, is_paid_on_time, is_overdue_open, is_discount_captured, is_credit_memo, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, amount_company_currency, open_amount_company_currency, open_amount_doc_currency, open_age_days, aging_bucket_key, is_foreign_currency, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_ap_payment: One row per supplier item in accounts payable (BSIK open or BSAK cleared: company code + document + fiscal year + line)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): invoice_document_number, due_date, discount_due_date, porg_code, amount_local, discount_percent, discount_available, ap_item_count, is_credit_memo, local_currency_code, group_currency_code, exchange_rate_to_group, open_amount_doc_currency, open_age_days, aging_bucket_key
WITH base AS (
  SELECT
    b.document_number AS document_number,
    b.fiscal_year AS fiscal_year,
    b.line_number AS line_item,
    b.posting_date AS posting_date,
    b.document_date AS document_date,
    b.zfbdt AS baseline_date,
    s1.augdt AS clearing_date,
    b.vendor_code AS vendor_code,
    b.company_code AS company_code,
    b.currency_code AS currency_code,
    b.payment_term_code AS payment_term_code,
    b.zlsch AS payment_method,
    b.zlspr AS payment_block,
    s1.augbl AS clearing_document_number,
    b.blart AS document_type,
    b.amount_document_currency AS amount_doc_currency,
    s1.wskto AS discount_taken,
    b.amount_local_currency AS amount_company_currency
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_open_items') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY company_code, vendor_code, fiscal_year, document_number, line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_cleared_items') t) x WHERE x._rn = 1) s1 ON b.company_code = s1.company_code AND b.vendor_code = s1.vendor_code AND b.fiscal_year = s1.fiscal_year AND b.document_number = s1.document_number AND b.line_number = s1.line_number
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  CONCAT(company_code, ':', document_number, ':', fiscal_year, ':', line_item) AS ap_item_primary_key,
  NULL AS invoice_document_number,
  COALESCE(CAST(date_format(posting_date,'yyyyMMdd') AS INT),0) AS posting_date_key,
  COALESCE(CAST(date_format(clearing_date,'yyyyMMdd') AS INT),0) AS clearing_date_key,
  NULL AS due_date,
  NULL AS discount_due_date,
  NULL AS porg_code,
  NULL AS amount_local,
  NULL AS discount_percent,
  NULL AS discount_available,
  datediff(clearing_date, baseline_date) AS days_to_pay,
  datediff(clearing_date, due_date) AS days_paid_late,
  NULL AS ap_item_count,
  CASE WHEN clearing_date IS NOT NULL THEN 1 ELSE 0 END AS is_cleared,
  CASE WHEN is_cleared = 1 AND clearing_date <= due_date THEN 1 ELSE 0 END AS is_paid_on_time,
  CASE WHEN is_cleared = 0 AND due_date < current_date() THEN 1 ELSE 0 END AS is_overdue_open,
  CASE WHEN discount_taken > 0 THEN 1 ELSE 0 END AS is_discount_captured,
  NULL AS is_credit_memo,
  NULL AS local_currency_code,
  NULL AS group_currency_code,
  NULL AS exchange_rate_to_group,
  CASE WHEN is_cleared = 0 THEN amount_company_currency ELSE 0 END AS open_amount_company_currency,
  NULL AS open_amount_doc_currency,
  NULL AS open_age_days,
  NULL AS aging_bucket_key,
  CASE WHEN currency_code <> local_currency_code THEN 1 ELSE 0 END AS is_foreign_currency,
  COALESCE(CAST(date_format(due_date,'yyyyMMdd') AS INT),0) AS due_date_key,
  CASE WHEN is_cleared = 1 AND discount_available > discount_taken THEN discount_available - discount_taken ELSE 0 END AS discount_lost,
  CASE WHEN is_cleared = 0 THEN amount_local ELSE 0 END AS open_amount_local,
  CASE WHEN is_cleared = 0 THEN datediff(current_date(), due_date) END AS days_overdue
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.ap_item_primary_key ORDER BY stg.ap_item_primary_key) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.ap_item_primary_key AS STRING) AS ap_item_primary_key,
    CAST(s.document_number AS STRING) AS document_number,
    CAST(s.fiscal_year AS STRING) AS fiscal_year,
    CAST(s.line_item AS STRING) AS line_item,
    CAST(COALESCE(f4._fk, -1) AS BIGINT) AS vendor_key,
    CAST(COALESCE(f5._fk, -1) AS BIGINT) AS vendor_company_code_key,
    CAST(-1 AS BIGINT) AS porg_key,
    CAST(s.invoice_document_number AS STRING) AS invoice_document_number,
    CAST(s.posting_date_key AS INT) AS posting_date_key,
    CAST(s.due_date_key AS INT) AS due_date_key,
    CAST(s.clearing_date_key AS INT) AS clearing_date_key,
    CAST(s.posting_date AS DATE) AS posting_date,
    CAST(s.document_date AS DATE) AS document_date,
    CAST(s.baseline_date AS DATE) AS baseline_date,
    CAST(s.due_date AS DATE) AS due_date,
    CAST(s.discount_due_date AS DATE) AS discount_due_date,
    CAST(s.clearing_date AS DATE) AS clearing_date,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.porg_code AS STRING) AS porg_code,
    CAST(s.currency_code AS STRING) AS currency_code,
    CAST(s.payment_term_code AS STRING) AS payment_term_code,
    CAST(s.payment_method AS STRING) AS payment_method,
    CAST(s.payment_block AS STRING) AS payment_block,
    CAST(s.clearing_document_number AS STRING) AS clearing_document_number,
    CAST(s.document_type AS STRING) AS document_type,
    CAST(s.amount_doc_currency AS DECIMAL(15,2)) AS amount_doc_currency,
    CAST(s.amount_local AS DECIMAL(15,2)) AS amount_local,
    CAST(s.discount_percent AS DECIMAL(5,3)) AS discount_percent,
    CAST(s.discount_available AS DECIMAL(15,2)) AS discount_available,
    CAST(s.discount_taken AS DECIMAL(15,2)) AS discount_taken,
    CAST(s.discount_lost AS DECIMAL(15,2)) AS discount_lost,
    CAST(s.open_amount_local AS DECIMAL(15,2)) AS open_amount_local,
    CAST(s.days_to_pay AS INT) AS days_to_pay,
    CAST(s.days_paid_late AS INT) AS days_paid_late,
    CAST(s.days_overdue AS INT) AS days_overdue,
    CAST(s.ap_item_count AS INT) AS ap_item_count,
    CAST(s.is_cleared AS BOOLEAN) AS is_cleared,
    CAST(s.is_paid_on_time AS BOOLEAN) AS is_paid_on_time,
    CAST(s.is_overdue_open AS BOOLEAN) AS is_overdue_open,
    CAST(s.is_discount_captured AS BOOLEAN) AS is_discount_captured,
    CAST(s.is_credit_memo AS BOOLEAN) AS is_credit_memo,
    CAST(COALESCE(f42._fk, -1) AS BIGINT) AS company_code_key,
    CAST(s.local_currency_code AS STRING) AS local_currency_code,
    CAST(s.group_currency_code AS STRING) AS group_currency_code,
    CAST(s.exchange_rate_to_group AS DECIMAL(18,6)) AS exchange_rate_to_group,
    CAST(s.amount_company_currency AS DECIMAL(15,2)) AS amount_company_currency,
    CAST(s.open_amount_company_currency AS DECIMAL(15,2)) AS open_amount_company_currency,
    CAST(s.open_amount_doc_currency AS DECIMAL(18,2)) AS open_amount_doc_currency,
    CAST(s.open_age_days AS INT) AS open_age_days,
    CAST(s.aging_bucket_key AS BIGINT) AS aging_bucket_key,
    CAST(s.is_foreign_currency AS BOOLEAN) AS is_foreign_currency
  FROM dedup s
  
LEFT JOIN (SELECT MIN(vendor_key) AS _fk, vendor_code AS _d_vendor_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted GROUP BY vendor_code) f4 ON s.vendor_code <=> f4._d_vendor_code  LEFT JOIN (SELECT MIN(vendor_company_code_key) AS _fk, vendor_code AS _d_vendor_code, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') WHERE NOT is_deleted GROUP BY vendor_code, company_code) f5 ON s.vendor_code <=> f5._d_vendor_code AND s.company_code <=> f5._d_company_code  LEFT JOIN (SELECT MIN(company_code_key) AS _fk, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE NOT is_deleted GROUP BY company_code) f42 ON s.company_code <=> f42._d_company_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(document_number AS STRING), '~'), COALESCE(CAST(fiscal_year AS STRING), '~'), COALESCE(CAST(line_item AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(vendor_company_code_key AS STRING), '~'), COALESCE(CAST(porg_key AS STRING), '~'), COALESCE(CAST(invoice_document_number AS STRING), '~'), COALESCE(CAST(posting_date_key AS STRING), '~'), COALESCE(CAST(due_date_key AS STRING), '~'), COALESCE(CAST(clearing_date_key AS STRING), '~'), COALESCE(CAST(posting_date AS STRING), '~'), COALESCE(CAST(document_date AS STRING), '~'), COALESCE(CAST(baseline_date AS STRING), '~'), COALESCE(CAST(due_date AS STRING), '~'), COALESCE(CAST(discount_due_date AS STRING), '~'), COALESCE(CAST(clearing_date AS STRING), '~'), COALESCE(CAST(vendor_code AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(porg_code AS STRING), '~'), COALESCE(CAST(currency_code AS STRING), '~'), COALESCE(CAST(payment_term_code AS STRING), '~'), COALESCE(CAST(payment_method AS STRING), '~'), COALESCE(CAST(payment_block AS STRING), '~'), COALESCE(CAST(clearing_document_number AS STRING), '~'), COALESCE(CAST(document_type AS STRING), '~'), COALESCE(CAST(amount_doc_currency AS STRING), '~'), COALESCE(CAST(amount_local AS STRING), '~'), COALESCE(CAST(discount_percent AS STRING), '~'), COALESCE(CAST(discount_available AS STRING), '~'), COALESCE(CAST(discount_taken AS STRING), '~'), COALESCE(CAST(discount_lost AS STRING), '~'), COALESCE(CAST(open_amount_local AS STRING), '~'), COALESCE(CAST(days_to_pay AS STRING), '~'), COALESCE(CAST(days_paid_late AS STRING), '~'), COALESCE(CAST(days_overdue AS STRING), '~'), COALESCE(CAST(ap_item_count AS STRING), '~'), COALESCE(CAST(is_cleared AS STRING), '~'), COALESCE(CAST(is_paid_on_time AS STRING), '~'), COALESCE(CAST(is_overdue_open AS STRING), '~'), COALESCE(CAST(is_discount_captured AS STRING), '~'), COALESCE(CAST(is_credit_memo AS STRING), '~'), COALESCE(CAST(company_code_key AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~'), COALESCE(CAST(group_currency_code AS STRING), '~'), COALESCE(CAST(exchange_rate_to_group AS STRING), '~'), COALESCE(CAST(amount_company_currency AS STRING), '~'), COALESCE(CAST(open_amount_company_currency AS STRING), '~'), COALESCE(CAST(open_amount_doc_currency AS STRING), '~'), COALESCE(CAST(open_age_days AS STRING), '~'), COALESCE(CAST(aging_bucket_key AS STRING), '~'), COALESCE(CAST(is_foreign_currency AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_ap_payment')) > 0, 'Source for fact_ap_payment is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_ap_payment') AS src
ON tgt.ap_item_primary_key <=> src.ap_item_primary_key AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.ap_item_primary_key = src.ap_item_primary_key,
    tgt.document_number = src.document_number,
    tgt.fiscal_year = src.fiscal_year,
    tgt.line_item = src.line_item,
    tgt.vendor_key = src.vendor_key,
    tgt.vendor_company_code_key = src.vendor_company_code_key,
    tgt.porg_key = src.porg_key,
    tgt.invoice_document_number = src.invoice_document_number,
    tgt.posting_date_key = src.posting_date_key,
    tgt.due_date_key = src.due_date_key,
    tgt.clearing_date_key = src.clearing_date_key,
    tgt.posting_date = src.posting_date,
    tgt.document_date = src.document_date,
    tgt.baseline_date = src.baseline_date,
    tgt.due_date = src.due_date,
    tgt.discount_due_date = src.discount_due_date,
    tgt.clearing_date = src.clearing_date,
    tgt.vendor_code = src.vendor_code,
    tgt.company_code = src.company_code,
    tgt.porg_code = src.porg_code,
    tgt.currency_code = src.currency_code,
    tgt.payment_term_code = src.payment_term_code,
    tgt.payment_method = src.payment_method,
    tgt.payment_block = src.payment_block,
    tgt.clearing_document_number = src.clearing_document_number,
    tgt.document_type = src.document_type,
    tgt.amount_doc_currency = src.amount_doc_currency,
    tgt.amount_local = src.amount_local,
    tgt.discount_percent = src.discount_percent,
    tgt.discount_available = src.discount_available,
    tgt.discount_taken = src.discount_taken,
    tgt.discount_lost = src.discount_lost,
    tgt.open_amount_local = src.open_amount_local,
    tgt.days_to_pay = src.days_to_pay,
    tgt.days_paid_late = src.days_paid_late,
    tgt.days_overdue = src.days_overdue,
    tgt.ap_item_count = src.ap_item_count,
    tgt.is_cleared = src.is_cleared,
    tgt.is_paid_on_time = src.is_paid_on_time,
    tgt.is_overdue_open = src.is_overdue_open,
    tgt.is_discount_captured = src.is_discount_captured,
    tgt.is_credit_memo = src.is_credit_memo,
    tgt.company_code_key = src.company_code_key,
    tgt.local_currency_code = src.local_currency_code,
    tgt.group_currency_code = src.group_currency_code,
    tgt.exchange_rate_to_group = src.exchange_rate_to_group,
    tgt.amount_company_currency = src.amount_company_currency,
    tgt.open_amount_company_currency = src.open_amount_company_currency,
    tgt.open_amount_doc_currency = src.open_amount_doc_currency,
    tgt.open_age_days = src.open_age_days,
    tgt.aging_bucket_key = src.aging_bucket_key,
    tgt.is_foreign_currency = src.is_foreign_currency,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (ap_item_primary_key, document_number, fiscal_year, line_item, vendor_key, vendor_company_code_key, porg_key, invoice_document_number, posting_date_key, due_date_key, clearing_date_key, posting_date, document_date, baseline_date, due_date, discount_due_date, clearing_date, vendor_code, company_code, porg_code, currency_code, payment_term_code, payment_method, payment_block, clearing_document_number, document_type, amount_doc_currency, amount_local, discount_percent, discount_available, discount_taken, discount_lost, open_amount_local, days_to_pay, days_paid_late, days_overdue, ap_item_count, is_cleared, is_paid_on_time, is_overdue_open, is_discount_captured, is_credit_memo, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, amount_company_currency, open_amount_company_currency, open_amount_doc_currency, open_age_days, aging_bucket_key, is_foreign_currency, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.ap_item_primary_key, src.document_number, src.fiscal_year, src.line_item, src.vendor_key, src.vendor_company_code_key, src.porg_key, src.invoice_document_number, src.posting_date_key, src.due_date_key, src.clearing_date_key, src.posting_date, src.document_date, src.baseline_date, src.due_date, src.discount_due_date, src.clearing_date, src.vendor_code, src.company_code, src.porg_code, src.currency_code, src.payment_term_code, src.payment_method, src.payment_block, src.clearing_document_number, src.document_type, src.amount_doc_currency, src.amount_local, src.discount_percent, src.discount_available, src.discount_taken, src.discount_lost, src.open_amount_local, src.days_to_pay, src.days_paid_late, src.days_overdue, src.ap_item_count, src.is_cleared, src.is_paid_on_time, src.is_overdue_open, src.is_discount_captured, src.is_credit_memo, src.company_code_key, src.local_currency_code, src.group_currency_code, src.exchange_rate_to_group, src.amount_company_currency, src.open_amount_company_currency, src.open_amount_doc_currency, src.open_age_days, src.aging_bucket_key, src.is_foreign_currency, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_ap_payment' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN vendor_company_code_key = -1 THEN 1 ELSE 0 END) AS vendor_company_code_key_unmatched, SUM(CASE WHEN porg_key = -1 THEN 1 ELSE 0 END) AS porg_key_unmatched, SUM(CASE WHEN company_code_key = -1 THEN 1 ELSE 0 END) AS company_code_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')
