-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_ap_payment
-- MAGIC **Supplier open and cleared items: payments, discounts and balances**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_ap_payment`: Supplier open and cleared items: payments, discounts and balances |
-- MAGIC | Object type | Fact: Accumulating snapshot (open to cleared) |
-- MAGIC | Grain | One row per supplier item in accounts payable (BSIK open or BSAK cleared: company code + document + fiscal year + line) |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `ap_item_primary_key` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `ap_item_primary_key` + `src_client` |
-- MAGIC | Readable primary key | ap_item_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 51 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `vendor_open_items` (BSIK): Open supplier items that are not paid yet<br>`vendor_cleared_items` (BSAK): Cleared supplier items: clearing date, clearing document and discount taken<br>`payment_terms` (T052): Baseline days and discount percent, used for due date and discount date<br>`fact_supplier_invoice (invoice link)` (gold table): Gold table the fact also reads<br>`dim_exchange_rates (currency conversion)` (gold table): Gold table the fact also reads |
-- MAGIC | Dimension keys (foreign keys) | `vendor_key` to `dim_vendor.vendor_key` (on vendor_code)<br>`vendor_company_code_key` to `dim_vendor_company_code.vendor_company_code_key` (on vendor_code, company_code)<br>`porg_key` to `dim_vendor_porg.vendor_porg_key` (on vendor_code, porg_code of the linked invoice)<br>`company_code_key` to `dim_company_code.company_code_key` (on company_code) |
-- MAGIC | Role-playing date keys | `posting_date_key`, `due_date_key`, `clearing_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `ap_item_primary_key`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 11 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Accumulating snapshot (open to cleared); atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. Accumulating snapshot: the same row is UPDATED as each milestone date is filled (Type 1 on the fact), with lag measures between milestones. |
-- MAGIC | KPIs fed | 23 On-time payment rate (primary)<br>24 Early-payment discount capture (primary)<br>25 Days payable outstanding (primary)<br>26 End-to-end P2P cycle time (supporting)<br>27 Cash conversion cycle (supporting)<br>36 Open invoice balance (primary)<br>44 Open FX exposure (primary) |
-- MAGIC | Columns still NULL (rule to confirm) | invoice_document_number, porg_code |
-- MAGIC | KPI calculation (from the columns of this table) | 23 On-time payment rate: SUM(is_paid_on_time) / SUM(is_cleared); month of clearing_date [Ready]<br>24 Early-payment discount capture: SUM(is_discount_captured) / (SUM(is_discount_captured) + COUNT(items with discount_lost > 0)); month of clearing_date [Ready (assumption)]<br>25 Days payable outstanding: SUM(open_amount_company_currency of open items) / SUM(consumption_value of fact_material_movement, last 12 months) x 365 (consumption value stands in for cost of goods sold) [Ready (assumption)]<br>36 Open invoice balance: SUM(open_amount_company_currency) of items with is_cleared = 0; month of posting_date [Ready (assumption)]<br>44 Open FX exposure: SUM(amount_doc_currency x exchange_rate_to_group) of open items with is_foreign_currency = 1 [Ready (assumption)] |
-- MAGIC | Fact behaviour | An open item (BSIK) is updated in place when it is cleared (BSAK); clearing_date is filled when it is paid. |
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
-- MAGIC | `ap_item_primary_key` | STRING | Keys | calculated in gold / BUKRS + BELNR + GJAHR + BUZEI | Company code, document, fiscal year and line joined. CONCAT(company_code, ':', document_number, ':', fiscal_year, ':', line_item) |
-- MAGIC | `document_number` | STRING | Keys | vendor_open_items, vendor_cleared_items / BELNR | Accounting document number. document_number |
-- MAGIC | `fiscal_year` | STRING | Keys | vendor_open_items, vendor_cleared_items / GJAHR | Fiscal year. fiscal_year |
-- MAGIC | `line_item` | STRING | Keys | vendor_open_items, vendor_cleared_items / BUZEI | Line item. line_item |
-- MAGIC | `vendor_key` | BIGINT | Keys | dim_vendor (gold lookup) | Derived in gold: vendor key. vendor_key via vendor_code; -1 if no match |
-- MAGIC | `vendor_company_code_key` | BIGINT | Keys | dim_vendor_company_code (gold lookup) | Derived in gold: vendor company code key. vendor_company_code_key via vendor_code + company_code; -1 if no match |
-- MAGIC | `porg_key` | BIGINT | Keys | dim_vendor_porg (gold lookup) | Derived in gold: porg key. vendor_porg_key via vendor_code + porg_code of the linked invoice; -1 if no match |
-- MAGIC | `invoice_document_number` | STRING | Keys | fact_supplier_invoice (gold) / AWKEY (confirm) | Logistics invoice document this item belongs to. invoice_document_number matched on the reference key of the accounting document |
-- MAGIC | `posting_date_key` | INT | Keys | derived from posting_date | Derived in gold: posting date key. YYYYMMDD integer of posting_date; 0 if null |
-- MAGIC | `due_date_key` | INT | Keys | derived from due_date | Derived in gold: due date key. YYYYMMDD integer of due_date; 0 if null |
-- MAGIC | `clearing_date_key` | INT | Keys | derived from clearing_date | Derived in gold: clearing date key. YYYYMMDD integer of clearing_date; 0 if null |
-- MAGIC | `posting_date` | DATE | Dates | vendor_open_items, vendor_cleared_items / BUDAT | Posting date. posting_date |
-- MAGIC | `document_date` | DATE | Dates | vendor_open_items, vendor_cleared_items / BLDAT | Document (invoice) date. document_date |
-- MAGIC | `baseline_date` | DATE | Dates | vendor_open_items, vendor_cleared_items / ZFBDT | Baseline date for the due date. baseline_date |
-- MAGIC | `due_date` | DATE | Dates | payment_terms / T052-ZTAG1 | baseline_date + net payment days (ZBD3T, else ZBD2T, else ZBD1T) |
-- MAGIC | `discount_due_date` | DATE | Dates | payment_terms / ZBD1T | baseline_date + cash discount days (ZBD1T) |
-- MAGIC | `clearing_date` | DATE | Dates | vendor_cleared_items / AUGDT | Date the item was cleared (paid); NULL while open. clearing_date |
-- MAGIC | `vendor_code` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / LIFNR | Vendor account number. vendor_code |
-- MAGIC | `company_code` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / BUKRS | Company code. company_code |
-- MAGIC | `porg_code` | STRING | Codes and text | fact_supplier_invoice (gold) / EKORG | Purchasing organization of the linked PO. porg_code of the linked invoice |
-- MAGIC | `currency_code` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / WAERS | Document currency. currency_code |
-- MAGIC | `payment_term_code` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / ZTERM | Terms of payment key. payment_term_code |
-- MAGIC | `payment_method` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / ZLSCH | Payment method. payment_method |
-- MAGIC | `payment_block` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / ZLSPR | Payment block key. payment_block |
-- MAGIC | `clearing_document_number` | STRING | Codes and text | vendor_cleared_items / AUGBL | Document that cleared the item (the payment). clearing_document_number |
-- MAGIC | `document_type` | STRING | Codes and text | vendor_open_items, vendor_cleared_items / BLART | Accounting document type. document_type |
-- MAGIC | `amount_doc_currency` | DECIMAL(15,2) | Measures and counts | vendor_open_items, vendor_cleared_items / WRBTR | Item amount in the document currency. amount_doc_currency |
-- MAGIC | `amount_local` | DECIMAL(15,2) | Measures and counts | calculated in gold | = amount_company_currency (DMBTR) |
-- MAGIC | `discount_percent` | DECIMAL(5,3) | Measures and counts | payment_terms / ZBD1P | Cash discount percent (ZBD1P) |
-- MAGIC | `discount_available` | DECIMAL(15,2) | Measures and counts | calculated in gold | amount_doc_currency x discount_percent / 100 |
-- MAGIC | `discount_taken` | DECIMAL(15,2) | Measures and counts | vendor_cleared_items / WSKTO (confirm) | Cash discount actually taken when the item was paid. discount_taken |
-- MAGIC | `discount_lost` | DECIMAL(15,2) | Measures and counts | calculated in gold | Discount offered but missed by paying late. CASE WHEN is_cleared = 1 AND discount_available > discount_taken THEN discount_available - discount_taken ELSE 0 END |
-- MAGIC | `open_amount_local` | DECIMAL(15,2) | Measures and counts | calculated in gold | Amount still owed to the supplier (payables balance). CASE WHEN is_cleared = 0 THEN amount_local ELSE 0 END |
-- MAGIC | `days_to_pay` | INT | Measures and counts | calculated in gold | Days from baseline date to payment. DATEDIFF(DAY, baseline_date, clearing_date) |
-- MAGIC | `days_paid_late` | INT | Measures and counts | calculated in gold | Days paid after the due date; negative = paid early. DATEDIFF(DAY, due_date, clearing_date) |
-- MAGIC | `days_overdue` | INT | Measures and counts | calculated in gold | Days an open item is past its due date, for ageing. CASE WHEN is_cleared = 0 THEN DATEDIFF(DAY, due_date, @today) END |
-- MAGIC | `ap_item_count` | INT | Measures and counts | calculated in gold | 1 per item |
-- MAGIC | `is_cleared` | BOOLEAN | Flags | calculated in gold | Item has been paid (cleared). CASE WHEN clearing_date IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `is_paid_on_time` | BOOLEAN | Flags | calculated in gold | Paid on or before the due date. CASE WHEN is_cleared = 1 AND clearing_date <= due_date THEN 1 ELSE 0 END |
-- MAGIC | `is_overdue_open` | BOOLEAN | Flags | calculated in gold | Still open and past its due date. CASE WHEN is_cleared = 0 AND due_date < @today THEN 1 ELSE 0 END |
-- MAGIC | `is_discount_captured` | BOOLEAN | Flags | calculated in gold | Early-payment discount was taken. CASE WHEN discount_taken > 0 THEN 1 ELSE 0 END |
-- MAGIC | `is_credit_memo` | BOOLEAN | Flags | calculated in gold / SHKZG (confirm) | 1 when the debit/credit indicator is S (debit on a vendor account) |
-- MAGIC | `company_code_key` | BIGINT | Keys | dim_company_code (gold lookup) / BSIK.BUKRS | Company code key (link to dim_company_code). company_code_key via company_code; -1 if no match |
-- MAGIC | `local_currency_code` | STRING | Currency | dim_company_code / T001.WAERS | Local currency of the company code (dim_company_code) |
-- MAGIC | `group_currency_code` | STRING | Currency | widget group_currency | Widget group_currency (default USD) |
-- MAGIC | `exchange_rate_to_group` | DECIMAL(18,6) | Currency | dim_exchange_rates / TCURR.UKURS | Latest rate from currency_code to the group currency (dim_exchange_rates) |
-- MAGIC | `amount_company_currency` | DECIMAL(15,2) | Measures and counts | vendor_open_items, vendor_cleared_items / BSIK.DMBTR | Item amount in the company (local) currency. amount_company_currency (SAP amount in local currency) |
-- MAGIC | `open_amount_company_currency` | DECIMAL(15,2) | Measures and counts | calculated / BSIK.DMBTR | Open amount in the company (local) currency. CASE WHEN is_cleared = 0 THEN amount_company_currency ELSE 0 END |
-- MAGIC | `open_amount_doc_currency` | DECIMAL(18,2) | Measures and counts | calculated / BSIK.WRBTR | amount_doc_currency for items not yet cleared, else 0 |
-- MAGIC | `open_age_days` | INT | Measures and counts | calculated | days from posting_date to today for items not yet cleared |
-- MAGIC | `aging_bucket_key` | BIGINT | Keys | dim_aging_bucket (gold lookup) | dim_aging_bucket of open_age_days |
-- MAGIC | `is_foreign_currency` | BOOLEAN | Flags | calculated | Document currency differs from company currency. CASE WHEN currency_code <> local_currency_code THEN 1 ELSE 0 END |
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
CREATE WIDGET TEXT group_currency DEFAULT 'USD';
CREATE WIDGET TEXT fx_rate_types DEFAULT 'M,D';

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

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_open_items')) > 0, 'Silver source vendor_open_items for fact_ap_payment is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment') AS tgt
USING (
/* source:begin */
SELECT ap_item_primary_key, document_number, fiscal_year, line_item, vendor_key, vendor_company_code_key, porg_key, invoice_document_number, posting_date_key, due_date_key, clearing_date_key, posting_date, document_date, baseline_date, due_date, discount_due_date, clearing_date, vendor_code, company_code, porg_code, currency_code, payment_term_code, payment_method, payment_block, clearing_document_number, document_type, amount_doc_currency, amount_local, discount_percent, discount_available, discount_taken, discount_lost, open_amount_local, days_to_pay, days_paid_late, days_overdue, ap_item_count, is_cleared, is_paid_on_time, is_overdue_open, is_discount_captured, is_credit_memo, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, amount_company_currency, open_amount_company_currency, open_amount_doc_currency, open_age_days, aging_bucket_key, is_foreign_currency, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg0 AS (
-- fact_ap_payment: One row per supplier item in accounts payable (BSIK open or BSAK cleared: company code + document + fiscal year + line)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): invoice_document_number, porg_code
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
    b.amount_local_currency AS amount_company_currency,
    b.zbd1t AS _zbd1t, b.zbd2t AS _zbd2t, b.zbd3t AS _zbd3t, b.zbd1p AS _zbd1p, b.shkzg AS _shkzg
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_open_items') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY company_code, vendor_code, fiscal_year, document_number, line_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.vendor_cleared_items') t) x WHERE x._rn = 1) s1 ON b.company_code = s1.company_code AND b.vendor_code = s1.vendor_code AND b.fiscal_year = s1.fiscal_year AND b.document_number = s1.document_number AND b.line_number = s1.line_number
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
),
fx AS (
  WITH prm AS (SELECT split(:fx_rate_types, ',') AS rt),
  norm AS (
    SELECT r.from_currency, r.to_currency, r.exchange_rate_date, array_position((SELECT rt FROM prm), r.rate_type) AS type_rank,
           CAST(CASE WHEN r.exchange_rate > 0 THEN r.exchange_rate ELSE 1 / NULLIF(abs(r.exchange_rate), 0) END * COALESCE(NULLIF(r.to_factor, 0), 1) / COALESCE(NULLIF(r.from_factor, 0), 1) AS DOUBLE) AS rate
    FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates') r
    WHERE COALESCE(r.is_deleted, false) = false AND r.exchange_rate IS NOT NULL AND r.exchange_rate <> 0
      AND array_contains((SELECT rt FROM prm), r.rate_type)),
  cand AS (
    SELECT n.from_currency AS currency, n.type_rank, n.exchange_rate_date AS rate_date, 1 AS pref, n.rate AS rate
    FROM norm n WHERE n.to_currency = :group_currency AND n.from_currency <> :group_currency
    UNION ALL
    SELECT n.to_currency, n.type_rank, n.exchange_rate_date, 2, 1 / NULLIF(n.rate, 0)
    FROM norm n WHERE n.from_currency = :group_currency AND n.to_currency <> :group_currency),
  ranked AS (SELECT c.*, ROW_NUMBER() OVER (PARTITION BY c.currency ORDER BY c.type_rank, c.rate_date DESC, c.pref) AS rn FROM cand c)
  SELECT currency AS _fx_ccy, rate AS _fx_rate FROM ranked WHERE rn = 1
  UNION ALL
  SELECT CAST(:group_currency AS STRING), CAST(1 AS DOUBLE)
),
cc AS (
  SELECT company_code AS _cc_code, MAX(local_currency_code) AS _cc_ccy
  FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE company_code_key > 0 AND COALESCE(is_deleted, false) = false GROUP BY company_code
)
SELECT base.*,
  CONCAT(company_code, ':', document_number, ':', fiscal_year, ':', line_item) AS ap_item_primary_key,
  NULL AS invoice_document_number,
  COALESCE(CAST(date_format(posting_date,'yyyyMMdd') AS INT),0) AS posting_date_key,
  COALESCE(CAST(date_format(clearing_date,'yyyyMMdd') AS INT),0) AS clearing_date_key,
  date_add(baseline_date, CAST(COALESCE(NULLIF(CAST(_zbd3t AS INT), 0), NULLIF(CAST(_zbd2t AS INT), 0), NULLIF(CAST(_zbd1t AS INT), 0), 0) AS INT)) AS due_date,
  date_add(baseline_date, CAST(COALESCE(CAST(_zbd1t AS INT), 0) AS INT)) AS discount_due_date,
  NULL AS porg_code,
  amount_company_currency AS amount_local,
  CAST(_zbd1p AS DECIMAL(9,3)) AS discount_percent,
  amount_doc_currency * COALESCE(discount_percent, 0) / 100 AS discount_available,
  datediff(clearing_date, baseline_date) AS days_to_pay,
  datediff(clearing_date, due_date) AS days_paid_late,
  1 AS ap_item_count,
  CASE WHEN clearing_date IS NOT NULL THEN 1 ELSE 0 END AS is_cleared,
  CASE WHEN is_cleared = 1 AND clearing_date <= due_date THEN 1 ELSE 0 END AS is_paid_on_time,
  CASE WHEN is_cleared = 0 AND due_date < current_date() THEN 1 ELSE 0 END AS is_overdue_open,
  CASE WHEN discount_taken > 0 THEN 1 ELSE 0 END AS is_discount_captured,
  CASE WHEN UPPER(TRIM(CAST(_shkzg AS STRING))) = 'S' THEN 1 ELSE 0 END AS is_credit_memo,
  cc._cc_ccy AS local_currency_code,
  CAST(:group_currency AS STRING) AS group_currency_code,
  fxg._fx_rate AS exchange_rate_to_group,
  CASE WHEN is_cleared = 0 THEN amount_company_currency ELSE 0 END AS open_amount_company_currency,
  CASE WHEN is_cleared = 0 THEN amount_doc_currency ELSE 0 END AS open_amount_doc_currency,
  CASE WHEN is_cleared = 0 THEN datediff(current_date(), posting_date) END AS open_age_days,
  CASE WHEN currency_code <> local_currency_code THEN 1 ELSE 0 END AS is_foreign_currency,
  COALESCE(CAST(date_format(due_date,'yyyyMMdd') AS INT),0) AS due_date_key,
  CASE WHEN is_cleared = 1 AND discount_available > discount_taken THEN discount_available - discount_taken ELSE 0 END AS discount_lost,
  CASE WHEN is_cleared = 0 THEN amount_local ELSE 0 END AS open_amount_local,
  CASE WHEN is_cleared = 0 THEN datediff(current_date(), due_date) END AS days_overdue
FROM base
LEFT JOIN cc ON cc._cc_code = base.company_code
LEFT JOIN fx fxg ON fxg._fx_ccy = base.currency_code
LEFT JOIN fx fxl ON fxl._fx_ccy = cc._cc_ccy
),
ab AS (SELECT aging_bucket_key AS _ab_key, days_from AS _ab_from, days_to AS _ab_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') WHERE aging_bucket_key > 0 AND COALESCE(is_deleted, false) = false),
stg AS (
  SELECT stg0.*, a._ab_key AS aging_bucket_key FROM stg0 LEFT JOIN ab a ON stg0.open_age_days BETWEEN a._ab_from AND a._ab_to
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
  
LEFT JOIN (SELECT vendor_key AS _fk, vendor_code AS _d_vendor_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted) f4 ON s.vendor_code <=> f4._d_vendor_code AND COALESCE(s.posting_date, CURRENT_DATE()) >= f4._eff_from AND COALESCE(s.posting_date, CURRENT_DATE()) < f4._eff_to  LEFT JOIN (SELECT MIN(vendor_company_code_key) AS _fk, vendor_code AS _d_vendor_code, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') WHERE NOT is_deleted GROUP BY vendor_code, company_code) f5 ON s.vendor_code <=> f5._d_vendor_code AND s.company_code <=> f5._d_company_code  LEFT JOIN (SELECT MIN(company_code_key) AS _fk, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE NOT is_deleted GROUP BY company_code) f42 ON s.company_code <=> f42._d_company_code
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
/* source:end */
) AS src
ON tgt.ap_item_primary_key <=> src.ap_item_primary_key AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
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
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (ap_item_primary_key, document_number, fiscal_year, line_item, vendor_key, vendor_company_code_key, porg_key, invoice_document_number, posting_date_key, due_date_key, clearing_date_key, posting_date, document_date, baseline_date, due_date, discount_due_date, clearing_date, vendor_code, company_code, porg_code, currency_code, payment_term_code, payment_method, payment_block, clearing_document_number, document_type, amount_doc_currency, amount_local, discount_percent, discount_available, discount_taken, discount_lost, open_amount_local, days_to_pay, days_paid_late, days_overdue, ap_item_count, is_cleared, is_paid_on_time, is_overdue_open, is_discount_captured, is_credit_memo, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, amount_company_currency, open_amount_company_currency, open_amount_doc_currency, open_age_days, aging_bucket_key, is_foreign_currency, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.ap_item_primary_key, src.document_number, src.fiscal_year, src.line_item, src.vendor_key, src.vendor_company_code_key, src.porg_key, src.invoice_document_number, src.posting_date_key, src.due_date_key, src.clearing_date_key, src.posting_date, src.document_date, src.baseline_date, src.due_date, src.discount_due_date, src.clearing_date, src.vendor_code, src.company_code, src.porg_code, src.currency_code, src.payment_term_code, src.payment_method, src.payment_block, src.clearing_document_number, src.document_type, src.amount_doc_currency, src.amount_local, src.discount_percent, src.discount_available, src.discount_taken, src.discount_lost, src.open_amount_local, src.days_to_pay, src.days_paid_late, src.days_overdue, src.ap_item_count, src.is_cleared, src.is_paid_on_time, src.is_overdue_open, src.is_discount_captured, src.is_credit_memo, src.company_code_key, src.local_currency_code, src.group_currency_code, src.exchange_rate_to_group, src.amount_company_currency, src.open_amount_company_currency, src.open_amount_doc_currency, src.open_age_days, src.aging_bucket_key, src.is_foreign_currency, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_ap_payment' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN vendor_company_code_key = -1 THEN 1 ELSE 0 END) AS vendor_company_code_key_unmatched, SUM(CASE WHEN porg_key = -1 THEN 1 ELSE 0 END) AS porg_key_unmatched, SUM(CASE WHEN company_code_key = -1 THEN 1 ELSE 0 END) AS company_code_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_ap_payment')
