-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_supplier_invoice
-- MAGIC **Supplier invoice lines, matched to PO and goods receipt**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_supplier_invoice`: Supplier invoice lines, matched to PO and goods receipt |
-- MAGIC | Object type | Fact: Transaction fact |
-- MAGIC | Grain | One row per supplier invoice line (RSEG: invoice document + fiscal year + line) |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `invoice_line_primary_key` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `invoice_line_primary_key` + `src_client` |
-- MAGIC | Readable primary key | invoice_line_primary_key = invoice_document_number:fiscal_year:invoice_line_no + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 66 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `supplier_invoice_header` (RBKP): Invoice header: vendor, company code, dates, currency, status, payment terms, entered by<br>`supplier_invoice_item` (RSEG): Base table: one row per invoice line with PO reference, quantity, amount and block reasons<br>`purchase_order_line_item` (EKPO): PO net price, used for price variance<br>`purchase_order_header` (EKKO): Purchasing org and PO creation date<br>`po_history` (EKBE): Goods receipt quantity and date, used for quantity variance and three-way match<br>`payment_terms` (T052): Baseline days and discount percent, used for due date and discount<br>`dim_exchange_rates (currency conversion)` (gold table): Gold table the fact also reads<br>`fact_po_order_line (PO line link and PO creation date)` (gold table): Gold table the fact also reads |
-- MAGIC | Dimension keys (foreign keys) | `vendor_key` to `dim_vendor.vendor_key` (on vendor_code)<br>`vendor_company_code_key` to `dim_vendor_company_code.vendor_company_code_key` (on vendor_code, company_code)<br>`porg_key` to `dim_vendor_porg.vendor_porg_key` (on vendor_code, porg_code)<br>`plant_key` to `dim_plant.plant_key` (on plant_code)<br>`material_key` to `dim_material.material_key` (on material_number, plant_code)<br>`material_plant_key` to `dim_material_plant.material_plant_key` (on material_number, plant_code)<br>`company_code_key` to `dim_company_code.company_code_key` (on company_code) |
-- MAGIC | Role-playing date keys | `invoice_date_key`, `posting_date_key`, `due_date_key`, `entry_date_key`: all join to `dim_date`, unknown date = 0 |
-- MAGIC | Degenerate dimensions | `invoice_document_number`, `fiscal_year`, `invoice_line_no`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 10 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Transaction fact; atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. |
-- MAGIC | KPIs fed | 3 Maverick spend (primary)<br>21 First-pass match rate (primary)<br>22 Three-way match rate (primary)<br>23 On-time payment rate (supporting)<br>24 Early-payment discount capture (supporting)<br>26 End-to-end P2P cycle time (supporting)<br>28 Spend under management (supporting) |
-- MAGIC | KPI calculation (from the columns of this table) | 3 Maverick spend: SUM(invoice_amount_group WHERE is_maverick = 1) / SUM(invoice_amount_group) [Ready]<br>21 First-pass match rate: SUM(is_first_pass x invoice_count) / SUM(invoice_count); first pass = the invoice document has no blocked line [Ready (assumption)]<br>22 Three-way match rate: SUM(is_three_way_match) / COUNT(*); match = PO referenced, goods receipt found, quantity and price inside the tolerance (widgets qty_tolerance_pct, price_tolerance_pct) [Ready (assumption)]<br>28 Spend under management: SUM(invoice_amount_group WHERE is_po_referenced = 1) / SUM(invoice_amount_group) (proxy: spend that follows the PO process) [Ready (assumption)] |
-- MAGIC | Fact behaviour | One row per invoice line, added when the invoice is posted. |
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
-- MAGIC | `invoice_line_primary_key` | STRING | Keys | calculated in gold / BELNR + GJAHR + BUZEI | Invoice document, fiscal year and line joined. CONCAT(invoice_document_number, ':', fiscal_year, ':', invoice_line_no) |
-- MAGIC | `invoice_document_number` | STRING | Keys | supplier_invoice_item / BELNR | Invoice document number. invoice_document_number |
-- MAGIC | `fiscal_year` | STRING | Keys | supplier_invoice_item / GJAHR | Fiscal year. fiscal_year |
-- MAGIC | `invoice_line_no` | STRING | Keys | supplier_invoice_item / BUZEI | Invoice line number. invoice_line_no |
-- MAGIC | `vendor_key` | BIGINT | Keys | dim_vendor (gold lookup) | Derived in gold: vendor key. vendor_key via vendor_code; -1 if no match |
-- MAGIC | `vendor_company_code_key` | BIGINT | Keys | dim_vendor_company_code (gold lookup) | Derived in gold: vendor company code key. vendor_company_code_key via vendor_code + company_code; -1 if no match |
-- MAGIC | `porg_key` | BIGINT | Keys | dim_vendor_porg (gold lookup) | Derived in gold: porg key. vendor_porg_key via vendor_code + porg_code; -1 if no match |
-- MAGIC | `plant_key` | BIGINT | Keys | dim_plant (gold lookup) | Derived in gold: plant key. plant_key via plant_code; -1 if no match |
-- MAGIC | `material_key` | BIGINT | Keys | dim_material (gold lookup) | Derived in gold: material key. material_key via material_number + plant_code; -1 if no match |
-- MAGIC | `po_line_primary_key` | STRING | Keys | calculated in gold / EBELN + EBELP | Link to fact_po_order_line. CONCAT(po_number, ':', po_line_number); NULL when no PO |
-- MAGIC | `invoice_date_key` | INT | Keys | derived from invoice_date | Derived in gold: invoice date key. YYYYMMDD integer of invoice_date; 0 if null |
-- MAGIC | `posting_date_key` | INT | Keys | derived from posting_date | Derived in gold: posting date key. YYYYMMDD integer of posting_date; 0 if null |
-- MAGIC | `due_date_key` | INT | Keys | derived from due_date | Derived in gold: due date key. YYYYMMDD integer of due_date; 0 if null |
-- MAGIC | `entry_date_key` | INT | Keys | derived from entry_date | Derived in gold: entry date key. YYYYMMDD integer of entry_date; 0 if null |
-- MAGIC | `material_plant_key` | BIGINT | Keys | dim_material_plant (gold lookup) | Foreign key to dim_material_plant. material_plant_key via material_number + plant_code; -1 if no match |
-- MAGIC | `invoice_date` | DATE | Dates | supplier_invoice_header / BLDAT | Invoice date on the supplier document. invoice_date |
-- MAGIC | `posting_date` | DATE | Dates | supplier_invoice_header / BUDAT | Posting date. posting_date |
-- MAGIC | `entry_date` | DATE | Dates | supplier_invoice_header / CPUDT | Date the invoice was entered in the system. entry_date |
-- MAGIC | `baseline_date` | DATE | Dates | supplier_invoice_header / ZFBDT | Baseline date for the payment due date. baseline_date |
-- MAGIC | `due_date` | DATE | Dates | payment_terms / T052-ZTAG1 | baseline_date + net payment days (ZBD3T, else ZBD2T, else ZBD1T) |
-- MAGIC | `first_goods_receipt_date` | DATE | Dates | po_history / EKBE-BUDAT | Posting date of the first goods receipt. MIN(posting_date) of goods receipts for the PO line |
-- MAGIC | `po_creation_date` | DATE | Dates | purchase_order_header / BEDAT | Date the PO was created. po_creation_date |
-- MAGIC | `vendor_code` | STRING | Codes and text | supplier_invoice_header / LIFNR | Vendor account number. vendor_code |
-- MAGIC | `company_code` | STRING | Codes and text | supplier_invoice_header / BUKRS | Company code. company_code |
-- MAGIC | `plant_code` | STRING | Codes and text | supplier_invoice_item / WERKS | Plant. plant_code |
-- MAGIC | `porg_code` | STRING | Codes and text | purchase_order_header / EKORG | Purchasing organization of the PO. porg_code |
-- MAGIC | `po_number` | STRING | Codes and text | supplier_invoice_item / EBELN | Purchase order number; blank for invoices without a PO. po_number |
-- MAGIC | `po_line_number` | STRING | Codes and text | supplier_invoice_item / EBELP | Purchase order line number. po_line_number |
-- MAGIC | `gr_document_number` | STRING | Codes and text | supplier_invoice_item / LFBNR | Goods receipt document the invoice refers to. gr_document_number |
-- MAGIC | `gr_document_year` | STRING | Codes and text | supplier_invoice_item / LFGJA | Fiscal year of the goods receipt. gr_document_year |
-- MAGIC | `material_number` | STRING | Codes and text | supplier_invoice_item / MATNR | Material number. material_number |
-- MAGIC | `invoice_reference` | STRING | Codes and text | supplier_invoice_header / XBLNR | Supplier invoice reference number. invoice_reference |
-- MAGIC | `document_type` | STRING | Codes and text | supplier_invoice_header / BLART | Document type. document_type |
-- MAGIC | `invoice_status_code` | STRING | Codes and text | supplier_invoice_header / RBSTAT | Invoice status (for example posted, parked). invoice_status_code |
-- MAGIC | `currency_code` | STRING | Codes and text | supplier_invoice_header / WAERS | Invoice currency. currency_code |
-- MAGIC | `payment_term_code` | STRING | Codes and text | supplier_invoice_header / ZTERM | Terms of payment key. payment_term_code |
-- MAGIC | `tax_code` | STRING | Codes and text | supplier_invoice_item / MWSKZ | Tax code. tax_code |
-- MAGIC | `block_reason_code` | STRING | Codes and text | supplier_invoice_item / SPGRP / SPGRM / SPGRC | Block reason on the line: price, quantity or other. block_reason_code |
-- MAGIC | `payment_block_code` | STRING | Codes and text | supplier_invoice_header / ZLSPR | Payment block key. payment_block_code |
-- MAGIC | `entered_by` | STRING | Codes and text | supplier_invoice_header / USNAM | User who entered the invoice. entered_by |
-- MAGIC | `transaction_code` | STRING | Codes and text | supplier_invoice_header / TCODE | Transaction used to enter the invoice. transaction_code |
-- MAGIC | `invoice_quantity` | DECIMAL(13,3) | Measures and counts | supplier_invoice_item / MENGE | Invoiced quantity. invoice_quantity |
-- MAGIC | `invoice_uom` | STRING | Codes and text | supplier_invoice_item / BSTME | Unit of the invoiced quantity. invoice_uom |
-- MAGIC | `invoice_amount` | DECIMAL(15,2) | Measures and counts | supplier_invoice_item / WRBTR | Invoice line amount in the invoice currency. invoice_amount |
-- MAGIC | `tax_amount` | DECIMAL(15,2) | Measures and counts | supplier_invoice_header / WMWST1 (confirm) | Tax amount. tax_amount |
-- MAGIC | `invoice_amount_local` | DECIMAL(15,2) | Measures and counts | calculated in gold | invoice_amount x rate to group / rate of the local currency |
-- MAGIC | `invoice_unit_price` | DECIMAL(13,4) | Measures and counts | calculated in gold | invoice_amount / invoice_quantity |
-- MAGIC | `po_net_price` | DECIMAL(13,2) | Measures and counts | purchase_order_line_item / NETPR | Net price on the PO line. net_price |
-- MAGIC | `price_variance_amount` | DECIMAL(15,2) | Measures and counts | calculated in gold | Derived in gold: price variance against the PO price. (invoice_unit_price - po_net_price) * invoice_quantity |
-- MAGIC | `gr_quantity` | DECIMAL(13,3) | Measures and counts | po_history / EKBE-MENGE | Goods receipt quantity for the PO line. SUM(goods receipt quantity) for the PO line |
-- MAGIC | `quantity_variance` | DECIMAL(13,3) | Measures and counts | calculated in gold | invoice_quantity - gr_quantity |
-- MAGIC | `discount_available` | DECIMAL(15,2) | Measures and counts | payment_terms / T052-ZPRZ1 | invoice_amount x cash discount percent (ZBD1P) / 100 |
-- MAGIC | `invoice_processing_days` | INT | Measures and counts | calculated in gold | Derived in gold: days from invoice date to posting. DATEDIFF(DAY, invoice_date, posting_date) |
-- MAGIC | `days_gr_to_invoice` | INT | Measures and counts | calculated in gold | Derived in gold: days from goods receipt to invoice posting. DATEDIFF(DAY, first_goods_receipt_date, posting_date) |
-- MAGIC | `invoice_count` | INT | Measures and counts | calculated in gold | 1 on the first line of each invoice document, else 0 (counts documents) |
-- MAGIC | `is_credit_memo` | BOOLEAN | Flags | calculated in gold / XRECH (confirm) | 1 when the invoice header indicator XRECH is not X |
-- MAGIC | `is_po_referenced` | BOOLEAN | Flags | calculated in gold | Derived in gold: invoice line refers to a PO. CASE WHEN NULLIF(TRIM(po_number), '') IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `is_blocked` | BOOLEAN | Flags | calculated in gold | Derived in gold: is blocked. CASE WHEN NULLIF(TRIM(block_reason_code), '') IS NOT NULL THEN 1 ELSE 0 END |
-- MAGIC | `is_first_pass` | BOOLEAN | Flags | calculated in gold | 1 when no line of the invoice document has a block reason |
-- MAGIC | `is_three_way_match` | BOOLEAN | Flags | calculated in gold | PO referenced, goods receipt found, quantity and unit price inside the tolerances (widgets qty_tolerance_pct 0, price_tolerance_pct 5) |
-- MAGIC | `is_maverick` | BOOLEAN | Flags | calculated in gold | Derived in gold: is maverick. CASE WHEN is_po_referenced = 0 OR po_creation_date > invoice_date THEN 1 ELSE 0 END |
-- MAGIC | `is_touchless` | BOOLEAN | Flags | calculated in gold | three-way match and not blocked |
-- MAGIC | `company_code_key` | BIGINT | Keys | dim_company_code (gold lookup) / RBKP.BUKRS | Company code key (link to dim_company_code). company_code_key via company_code; -1 if no match |
-- MAGIC | `local_currency_code` | STRING | Currency | dim_company_code / T001.WAERS | Local currency of the company code (dim_company_code) |
-- MAGIC | `group_currency_code` | STRING | KPI | widget group_currency | Group (reporting) currency, default USD |
-- MAGIC | `exchange_rate_to_group` | DECIMAL(18,6) | KPI | dim_exchange_rates | Latest rate from currency_code to the group currency (rate types M then D, SAP factors applied, rates stored in either direction) |
-- MAGIC | `invoice_amount_group` | DECIMAL(18,2) | KPI | calculated | invoice_amount x exchange_rate_to_group |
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
CREATE WIDGET TEXT qty_tolerance_pct DEFAULT '0';
CREATE WIDGET TEXT price_tolerance_pct DEFAULT '5';

-- COMMAND ----------

-- Same setting as Silver: invalid values become NULL and divide-by-zero gives NULL instead of stopping the load
SET spark.sql.ansi.enabled = false

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema)

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice') (
  invoice_line_primary_key STRING,
  invoice_document_number STRING,
  fiscal_year STRING,
  invoice_line_no STRING,
  vendor_key BIGINT,
  vendor_company_code_key BIGINT,
  porg_key BIGINT,
  plant_key BIGINT,
  material_key BIGINT,
  po_line_primary_key STRING,
  invoice_date_key INT,
  posting_date_key INT,
  due_date_key INT,
  entry_date_key INT,
  material_plant_key BIGINT,
  invoice_date DATE,
  posting_date DATE,
  entry_date DATE,
  baseline_date DATE,
  due_date DATE,
  first_goods_receipt_date DATE,
  po_creation_date DATE,
  vendor_code STRING,
  company_code STRING,
  plant_code STRING,
  porg_code STRING,
  po_number STRING,
  po_line_number STRING,
  gr_document_number STRING,
  gr_document_year STRING,
  material_number STRING,
  invoice_reference STRING,
  document_type STRING,
  invoice_status_code STRING,
  currency_code STRING,
  payment_term_code STRING,
  tax_code STRING,
  block_reason_code STRING,
  payment_block_code STRING,
  entered_by STRING,
  transaction_code STRING,
  invoice_quantity DECIMAL(13,3),
  invoice_uom STRING,
  invoice_amount DECIMAL(15,2),
  tax_amount DECIMAL(15,2),
  invoice_amount_local DECIMAL(15,2),
  invoice_unit_price DECIMAL(13,4),
  po_net_price DECIMAL(13,2),
  price_variance_amount DECIMAL(15,2),
  gr_quantity DECIMAL(13,3),
  quantity_variance DECIMAL(13,3),
  discount_available DECIMAL(15,2),
  invoice_processing_days INT,
  days_gr_to_invoice INT,
  invoice_count INT,
  is_credit_memo BOOLEAN,
  is_po_referenced BOOLEAN,
  is_blocked BOOLEAN,
  is_first_pass BOOLEAN,
  is_three_way_match BOOLEAN,
  is_maverick BOOLEAN,
  is_touchless BOOLEAN,
  company_code_key BIGINT,
  local_currency_code STRING,
  group_currency_code STRING,
  exchange_rate_to_group DECIMAL(18,6),
  invoice_amount_group DECIMAL(18,2),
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.supplier_invoice_header')) > 0, 'Silver source supplier_invoice_header for fact_supplier_invoice is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice') AS tgt
USING (
/* source:begin */
SELECT invoice_line_primary_key, invoice_document_number, fiscal_year, invoice_line_no, vendor_key, vendor_company_code_key, porg_key, plant_key, material_key, po_line_primary_key, invoice_date_key, posting_date_key, due_date_key, entry_date_key, material_plant_key, invoice_date, posting_date, entry_date, baseline_date, due_date, first_goods_receipt_date, po_creation_date, vendor_code, company_code, plant_code, porg_code, po_number, po_line_number, gr_document_number, gr_document_year, material_number, invoice_reference, document_type, invoice_status_code, currency_code, payment_term_code, tax_code, block_reason_code, payment_block_code, entered_by, transaction_code, invoice_quantity, invoice_uom, invoice_amount, tax_amount, invoice_amount_local, invoice_unit_price, po_net_price, price_variance_amount, gr_quantity, quantity_variance, discount_available, invoice_processing_days, days_gr_to_invoice, invoice_count, is_credit_memo, is_po_referenced, is_blocked, is_first_pass, is_three_way_match, is_maverick, is_touchless, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, invoice_amount_group, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_supplier_invoice: One row per supplier invoice line (RSEG: invoice document + fiscal year + line)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): none
WITH base AS (
  SELECT
    s1.document_number AS invoice_document_number,
    s1.fiscal_year AS fiscal_year,
    s1.line_number AS invoice_line_no,
    b.document_date AS invoice_date,
    b.posting_date AS posting_date,
    b.entry_date AS entry_date,
    b.zfbdt AS baseline_date,
    s4.posting_date AS first_goods_receipt_date,
    s3.document_date AS po_creation_date,
    b.vendor_code AS vendor_code,
    b.company_code AS company_code,
    s1.plant_code AS plant_code,
    s3.porg_code AS porg_code,
    s1.po_number AS po_number,
    s1.po_line_number AS po_line_number,
    s1.lfbnr AS gr_document_number,
    s1.lfgja AS gr_document_year,
    s1.material_number AS material_number,
    b.xblnr AS invoice_reference,
    b.blart AS document_type,
    b.rbstat AS invoice_status_code,
    b.currency_code AS currency_code,
    b.payment_term_code AS payment_term_code,
    s1.mwskz AS tax_code,
    s1.spgrp AS block_reason_code,
    b.zlspr AS payment_block_code,
    b.usnam AS entered_by,
    b.tcode AS transaction_code,
    s1.quantity AS invoice_quantity,
    s1.bstme AS invoice_uom,
    s1.amount_document_currency AS invoice_amount,
    b.wmwst1 AS tax_amount,
    s2.net_price AS po_net_price,
    s4.quantity AS gr_quantity,
    b.zbd1t AS _zbd1t, b.zbd2t AS _zbd2t, b.zbd3t AS _zbd3t, b.zbd1p AS _zbd1p, b.xrech AS _xrech
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.supplier_invoice_header') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY document_number, fiscal_year ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.supplier_invoice_item') t) x WHERE x._rn = 1) s1 ON b.document_number = s1.document_number AND b.fiscal_year = s1.fiscal_year
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_line_item') t) x WHERE x._rn = 1) s2 ON b.client = s2.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_header') t) x WHERE x._rn = 1) s3 ON b.client = s3.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, fiscal_year ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_history') t) x WHERE x._rn = 1) s4 ON b.client = s4.client AND b.fiscal_year = s4.fiscal_year
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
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
  CONCAT(invoice_document_number, ':', fiscal_year, ':', invoice_line_no) AS invoice_line_primary_key,
  CONCAT_WS(':', invoice_document_number, fiscal_year, invoice_line_no) AS po_line_primary_key,
  COALESCE(CAST(date_format(invoice_date,'yyyyMMdd') AS INT),0) AS invoice_date_key,
  COALESCE(CAST(date_format(posting_date,'yyyyMMdd') AS INT),0) AS posting_date_key,
  COALESCE(CAST(date_format(entry_date,'yyyyMMdd') AS INT),0) AS entry_date_key,
  date_add(baseline_date, CAST(COALESCE(NULLIF(CAST(_zbd3t AS INT), 0), NULLIF(CAST(_zbd2t AS INT), 0), NULLIF(CAST(_zbd1t AS INT), 0), 0) AS INT)) AS due_date,
  invoice_amount * fxg._fx_rate / NULLIF(fxl._fx_rate, 0) AS invoice_amount_local,
  invoice_amount / NULLIF(invoice_quantity, 0) AS invoice_unit_price,
  (invoice_unit_price - po_net_price) * invoice_quantity AS price_variance_amount,
  invoice_quantity - gr_quantity AS quantity_variance,
  invoice_amount * COALESCE(CAST(_zbd1p AS DECIMAL(9,3)), 0) / 100 AS discount_available,
  datediff(posting_date, invoice_date) AS invoice_processing_days,
  datediff(posting_date, first_goods_receipt_date) AS days_gr_to_invoice,
  CASE WHEN ROW_NUMBER() OVER (PARTITION BY invoice_document_number, fiscal_year ORDER BY invoice_line_no) = 1 THEN 1 ELSE 0 END AS invoice_count,
  CASE WHEN COALESCE(UPPER(TRIM(CAST(_xrech AS STRING))), '') = 'X' THEN 0 ELSE 1 END AS is_credit_memo,
  CASE WHEN NULLIF(TRIM(po_number), '') IS NOT NULL THEN 1 ELSE 0 END AS is_po_referenced,
  CASE WHEN NULLIF(TRIM(block_reason_code), '') IS NOT NULL THEN 1 ELSE 0 END AS is_blocked,
  CASE WHEN MAX(CASE WHEN NULLIF(TRIM(block_reason_code), '') IS NOT NULL THEN 1 ELSE 0 END) OVER (PARTITION BY invoice_document_number, fiscal_year) = 0 THEN 1 ELSE 0 END AS is_first_pass,
  CASE WHEN is_po_referenced = 1 AND gr_quantity > 0 AND po_net_price > 0 AND invoice_quantity > 0 AND abs(invoice_quantity - gr_quantity) <= gr_quantity * CAST(:qty_tolerance_pct AS DOUBLE) / 100 AND abs(invoice_unit_price - po_net_price) <= po_net_price * CAST(:price_tolerance_pct AS DOUBLE) / 100 THEN 1 ELSE 0 END AS is_three_way_match,
  CASE WHEN is_po_referenced = 0 OR po_creation_date > invoice_date THEN 1 ELSE 0 END AS is_maverick,
  CAST(:group_currency AS STRING) AS group_currency_code,
  fxg._fx_rate AS exchange_rate_to_group,
  invoice_amount * fxg._fx_rate AS invoice_amount_group,
  CASE WHEN is_three_way_match = 1 AND is_blocked = 0 THEN 1 ELSE 0 END AS is_touchless,
  cc._cc_ccy AS local_currency_code,
  COALESCE(CAST(date_format(due_date,'yyyyMMdd') AS INT),0) AS due_date_key
FROM base
LEFT JOIN cc ON cc._cc_code = base.company_code
LEFT JOIN fx fxg ON fxg._fx_ccy = base.currency_code
LEFT JOIN fx fxl ON fxl._fx_ccy = cc._cc_ccy
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.invoice_line_primary_key ORDER BY stg.invoice_line_primary_key) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.invoice_line_primary_key AS STRING) AS invoice_line_primary_key,
    CAST(s.invoice_document_number AS STRING) AS invoice_document_number,
    CAST(s.fiscal_year AS STRING) AS fiscal_year,
    CAST(s.invoice_line_no AS STRING) AS invoice_line_no,
    CAST(COALESCE(f4._fk, -1) AS BIGINT) AS vendor_key,
    CAST(COALESCE(f5._fk, -1) AS BIGINT) AS vendor_company_code_key,
    CAST(COALESCE(f6._fk, -1) AS BIGINT) AS porg_key,
    CAST(COALESCE(f7._fk, -1) AS BIGINT) AS plant_key,
    CAST(COALESCE(f8._fk, -1) AS BIGINT) AS material_key,
    CAST(s.po_line_primary_key AS STRING) AS po_line_primary_key,
    CAST(s.invoice_date_key AS INT) AS invoice_date_key,
    CAST(s.posting_date_key AS INT) AS posting_date_key,
    CAST(s.due_date_key AS INT) AS due_date_key,
    CAST(s.entry_date_key AS INT) AS entry_date_key,
    CAST(COALESCE(f14._fk, -1) AS BIGINT) AS material_plant_key,
    CAST(s.invoice_date AS DATE) AS invoice_date,
    CAST(s.posting_date AS DATE) AS posting_date,
    CAST(s.entry_date AS DATE) AS entry_date,
    CAST(s.baseline_date AS DATE) AS baseline_date,
    CAST(s.due_date AS DATE) AS due_date,
    CAST(s.first_goods_receipt_date AS DATE) AS first_goods_receipt_date,
    CAST(s.po_creation_date AS DATE) AS po_creation_date,
    CAST(s.vendor_code AS STRING) AS vendor_code,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.porg_code AS STRING) AS porg_code,
    CAST(s.po_number AS STRING) AS po_number,
    CAST(s.po_line_number AS STRING) AS po_line_number,
    CAST(s.gr_document_number AS STRING) AS gr_document_number,
    CAST(s.gr_document_year AS STRING) AS gr_document_year,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.invoice_reference AS STRING) AS invoice_reference,
    CAST(s.document_type AS STRING) AS document_type,
    CAST(s.invoice_status_code AS STRING) AS invoice_status_code,
    CAST(s.currency_code AS STRING) AS currency_code,
    CAST(s.payment_term_code AS STRING) AS payment_term_code,
    CAST(s.tax_code AS STRING) AS tax_code,
    CAST(s.block_reason_code AS STRING) AS block_reason_code,
    CAST(s.payment_block_code AS STRING) AS payment_block_code,
    CAST(s.entered_by AS STRING) AS entered_by,
    CAST(s.transaction_code AS STRING) AS transaction_code,
    CAST(s.invoice_quantity AS DECIMAL(13,3)) AS invoice_quantity,
    CAST(s.invoice_uom AS STRING) AS invoice_uom,
    CAST(s.invoice_amount AS DECIMAL(15,2)) AS invoice_amount,
    CAST(s.tax_amount AS DECIMAL(15,2)) AS tax_amount,
    CAST(s.invoice_amount_local AS DECIMAL(15,2)) AS invoice_amount_local,
    CAST(s.invoice_unit_price AS DECIMAL(13,4)) AS invoice_unit_price,
    CAST(s.po_net_price AS DECIMAL(13,2)) AS po_net_price,
    CAST(s.price_variance_amount AS DECIMAL(15,2)) AS price_variance_amount,
    CAST(s.gr_quantity AS DECIMAL(13,3)) AS gr_quantity,
    CAST(s.quantity_variance AS DECIMAL(13,3)) AS quantity_variance,
    CAST(s.discount_available AS DECIMAL(15,2)) AS discount_available,
    CAST(s.invoice_processing_days AS INT) AS invoice_processing_days,
    CAST(s.days_gr_to_invoice AS INT) AS days_gr_to_invoice,
    CAST(s.invoice_count AS INT) AS invoice_count,
    CAST(s.is_credit_memo AS BOOLEAN) AS is_credit_memo,
    CAST(s.is_po_referenced AS BOOLEAN) AS is_po_referenced,
    CAST(s.is_blocked AS BOOLEAN) AS is_blocked,
    CAST(s.is_first_pass AS BOOLEAN) AS is_first_pass,
    CAST(s.is_three_way_match AS BOOLEAN) AS is_three_way_match,
    CAST(s.is_maverick AS BOOLEAN) AS is_maverick,
    CAST(s.is_touchless AS BOOLEAN) AS is_touchless,
    CAST(COALESCE(f62._fk, -1) AS BIGINT) AS company_code_key,
    CAST(s.local_currency_code AS STRING) AS local_currency_code,
    CAST(s.group_currency_code AS STRING) AS group_currency_code,
    CAST(s.exchange_rate_to_group AS DECIMAL(18,6)) AS exchange_rate_to_group,
    CAST(s.invoice_amount_group AS DECIMAL(18,2)) AS invoice_amount_group
  FROM dedup s
  
LEFT JOIN (SELECT vendor_key AS _fk, vendor_code AS _d_vendor_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted) f4 ON s.vendor_code <=> f4._d_vendor_code AND COALESCE(s.invoice_date, CURRENT_DATE()) >= f4._eff_from AND COALESCE(s.invoice_date, CURRENT_DATE()) < f4._eff_to  LEFT JOIN (SELECT MIN(vendor_company_code_key) AS _fk, vendor_code AS _d_vendor_code, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') WHERE NOT is_deleted GROUP BY vendor_code, company_code) f5 ON s.vendor_code <=> f5._d_vendor_code AND s.company_code <=> f5._d_company_code  LEFT JOIN (SELECT MIN(vendor_porg_key) AS _fk, vendor_code AS _d_vendor_code, porg_code AS _d_porg_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') WHERE NOT is_deleted GROUP BY vendor_code, porg_code) f6 ON s.vendor_code <=> f6._d_vendor_code AND s.porg_code <=> f6._d_porg_code  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f7 ON s.plant_code <=> f7._d_plant_code  LEFT JOIN (SELECT material_key AS _fk, material_number AS _d_material_number, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted) f8 ON s.material_number <=> f8._d_material_number AND COALESCE(s.invoice_date, CURRENT_DATE()) >= f8._eff_from AND COALESCE(s.invoice_date, CURRENT_DATE()) < f8._eff_to  LEFT JOIN (SELECT material_plant_key AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code, CAST(effective_from_timestamp AS DATE) AS _eff_from, CAST(effective_to_timestamp AS DATE) AS _eff_to FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted) f14 ON s.material_number <=> f14._d_material_number AND s.plant_code <=> f14._d_plant_code AND COALESCE(s.invoice_date, CURRENT_DATE()) >= f14._eff_from AND COALESCE(s.invoice_date, CURRENT_DATE()) < f14._eff_to  LEFT JOIN (SELECT MIN(company_code_key) AS _fk, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE NOT is_deleted GROUP BY company_code) f62 ON s.company_code <=> f62._d_company_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(invoice_document_number AS STRING), '~'), COALESCE(CAST(fiscal_year AS STRING), '~'), COALESCE(CAST(invoice_line_no AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(vendor_company_code_key AS STRING), '~'), COALESCE(CAST(porg_key AS STRING), '~'), COALESCE(CAST(plant_key AS STRING), '~'), COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(po_line_primary_key AS STRING), '~'), COALESCE(CAST(invoice_date_key AS STRING), '~'), COALESCE(CAST(posting_date_key AS STRING), '~'), COALESCE(CAST(due_date_key AS STRING), '~'), COALESCE(CAST(entry_date_key AS STRING), '~'), COALESCE(CAST(material_plant_key AS STRING), '~'), COALESCE(CAST(invoice_date AS STRING), '~'), COALESCE(CAST(posting_date AS STRING), '~'), COALESCE(CAST(entry_date AS STRING), '~'), COALESCE(CAST(baseline_date AS STRING), '~'), COALESCE(CAST(due_date AS STRING), '~'), COALESCE(CAST(first_goods_receipt_date AS STRING), '~'), COALESCE(CAST(po_creation_date AS STRING), '~'), COALESCE(CAST(vendor_code AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(porg_code AS STRING), '~'), COALESCE(CAST(po_number AS STRING), '~'), COALESCE(CAST(po_line_number AS STRING), '~'), COALESCE(CAST(gr_document_number AS STRING), '~'), COALESCE(CAST(gr_document_year AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(invoice_reference AS STRING), '~'), COALESCE(CAST(document_type AS STRING), '~'), COALESCE(CAST(invoice_status_code AS STRING), '~'), COALESCE(CAST(currency_code AS STRING), '~'), COALESCE(CAST(payment_term_code AS STRING), '~'), COALESCE(CAST(tax_code AS STRING), '~'), COALESCE(CAST(block_reason_code AS STRING), '~'), COALESCE(CAST(payment_block_code AS STRING), '~'), COALESCE(CAST(entered_by AS STRING), '~'), COALESCE(CAST(transaction_code AS STRING), '~'), COALESCE(CAST(invoice_quantity AS STRING), '~'), COALESCE(CAST(invoice_uom AS STRING), '~'), COALESCE(CAST(invoice_amount AS STRING), '~'), COALESCE(CAST(tax_amount AS STRING), '~'), COALESCE(CAST(invoice_amount_local AS STRING), '~'), COALESCE(CAST(invoice_unit_price AS STRING), '~'), COALESCE(CAST(po_net_price AS STRING), '~'), COALESCE(CAST(price_variance_amount AS STRING), '~'), COALESCE(CAST(gr_quantity AS STRING), '~'), COALESCE(CAST(quantity_variance AS STRING), '~'), COALESCE(CAST(discount_available AS STRING), '~'), COALESCE(CAST(invoice_processing_days AS STRING), '~'), COALESCE(CAST(days_gr_to_invoice AS STRING), '~'), COALESCE(CAST(invoice_count AS STRING), '~'), COALESCE(CAST(is_credit_memo AS STRING), '~'), COALESCE(CAST(is_po_referenced AS STRING), '~'), COALESCE(CAST(is_blocked AS STRING), '~'), COALESCE(CAST(is_first_pass AS STRING), '~'), COALESCE(CAST(is_three_way_match AS STRING), '~'), COALESCE(CAST(is_maverick AS STRING), '~'), COALESCE(CAST(is_touchless AS STRING), '~'), COALESCE(CAST(company_code_key AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~'), COALESCE(CAST(group_currency_code AS STRING), '~'), COALESCE(CAST(exchange_rate_to_group AS STRING), '~'), COALESCE(CAST(invoice_amount_group AS STRING), '~')), 256) AS row_hash,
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
ON tgt.invoice_line_primary_key <=> src.invoice_line_primary_key AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.invoice_line_primary_key = src.invoice_line_primary_key,
    tgt.invoice_document_number = src.invoice_document_number,
    tgt.fiscal_year = src.fiscal_year,
    tgt.invoice_line_no = src.invoice_line_no,
    tgt.vendor_key = src.vendor_key,
    tgt.vendor_company_code_key = src.vendor_company_code_key,
    tgt.porg_key = src.porg_key,
    tgt.plant_key = src.plant_key,
    tgt.material_key = src.material_key,
    tgt.po_line_primary_key = src.po_line_primary_key,
    tgt.invoice_date_key = src.invoice_date_key,
    tgt.posting_date_key = src.posting_date_key,
    tgt.due_date_key = src.due_date_key,
    tgt.entry_date_key = src.entry_date_key,
    tgt.material_plant_key = src.material_plant_key,
    tgt.invoice_date = src.invoice_date,
    tgt.posting_date = src.posting_date,
    tgt.entry_date = src.entry_date,
    tgt.baseline_date = src.baseline_date,
    tgt.due_date = src.due_date,
    tgt.first_goods_receipt_date = src.first_goods_receipt_date,
    tgt.po_creation_date = src.po_creation_date,
    tgt.vendor_code = src.vendor_code,
    tgt.company_code = src.company_code,
    tgt.plant_code = src.plant_code,
    tgt.porg_code = src.porg_code,
    tgt.po_number = src.po_number,
    tgt.po_line_number = src.po_line_number,
    tgt.gr_document_number = src.gr_document_number,
    tgt.gr_document_year = src.gr_document_year,
    tgt.material_number = src.material_number,
    tgt.invoice_reference = src.invoice_reference,
    tgt.document_type = src.document_type,
    tgt.invoice_status_code = src.invoice_status_code,
    tgt.currency_code = src.currency_code,
    tgt.payment_term_code = src.payment_term_code,
    tgt.tax_code = src.tax_code,
    tgt.block_reason_code = src.block_reason_code,
    tgt.payment_block_code = src.payment_block_code,
    tgt.entered_by = src.entered_by,
    tgt.transaction_code = src.transaction_code,
    tgt.invoice_quantity = src.invoice_quantity,
    tgt.invoice_uom = src.invoice_uom,
    tgt.invoice_amount = src.invoice_amount,
    tgt.tax_amount = src.tax_amount,
    tgt.invoice_amount_local = src.invoice_amount_local,
    tgt.invoice_unit_price = src.invoice_unit_price,
    tgt.po_net_price = src.po_net_price,
    tgt.price_variance_amount = src.price_variance_amount,
    tgt.gr_quantity = src.gr_quantity,
    tgt.quantity_variance = src.quantity_variance,
    tgt.discount_available = src.discount_available,
    tgt.invoice_processing_days = src.invoice_processing_days,
    tgt.days_gr_to_invoice = src.days_gr_to_invoice,
    tgt.invoice_count = src.invoice_count,
    tgt.is_credit_memo = src.is_credit_memo,
    tgt.is_po_referenced = src.is_po_referenced,
    tgt.is_blocked = src.is_blocked,
    tgt.is_first_pass = src.is_first_pass,
    tgt.is_three_way_match = src.is_three_way_match,
    tgt.is_maverick = src.is_maverick,
    tgt.is_touchless = src.is_touchless,
    tgt.company_code_key = src.company_code_key,
    tgt.local_currency_code = src.local_currency_code,
    tgt.group_currency_code = src.group_currency_code,
    tgt.exchange_rate_to_group = src.exchange_rate_to_group,
    tgt.invoice_amount_group = src.invoice_amount_group,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (invoice_line_primary_key, invoice_document_number, fiscal_year, invoice_line_no, vendor_key, vendor_company_code_key, porg_key, plant_key, material_key, po_line_primary_key, invoice_date_key, posting_date_key, due_date_key, entry_date_key, material_plant_key, invoice_date, posting_date, entry_date, baseline_date, due_date, first_goods_receipt_date, po_creation_date, vendor_code, company_code, plant_code, porg_code, po_number, po_line_number, gr_document_number, gr_document_year, material_number, invoice_reference, document_type, invoice_status_code, currency_code, payment_term_code, tax_code, block_reason_code, payment_block_code, entered_by, transaction_code, invoice_quantity, invoice_uom, invoice_amount, tax_amount, invoice_amount_local, invoice_unit_price, po_net_price, price_variance_amount, gr_quantity, quantity_variance, discount_available, invoice_processing_days, days_gr_to_invoice, invoice_count, is_credit_memo, is_po_referenced, is_blocked, is_first_pass, is_three_way_match, is_maverick, is_touchless, company_code_key, local_currency_code, group_currency_code, exchange_rate_to_group, invoice_amount_group, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.invoice_line_primary_key, src.invoice_document_number, src.fiscal_year, src.invoice_line_no, src.vendor_key, src.vendor_company_code_key, src.porg_key, src.plant_key, src.material_key, src.po_line_primary_key, src.invoice_date_key, src.posting_date_key, src.due_date_key, src.entry_date_key, src.material_plant_key, src.invoice_date, src.posting_date, src.entry_date, src.baseline_date, src.due_date, src.first_goods_receipt_date, src.po_creation_date, src.vendor_code, src.company_code, src.plant_code, src.porg_code, src.po_number, src.po_line_number, src.gr_document_number, src.gr_document_year, src.material_number, src.invoice_reference, src.document_type, src.invoice_status_code, src.currency_code, src.payment_term_code, src.tax_code, src.block_reason_code, src.payment_block_code, src.entered_by, src.transaction_code, src.invoice_quantity, src.invoice_uom, src.invoice_amount, src.tax_amount, src.invoice_amount_local, src.invoice_unit_price, src.po_net_price, src.price_variance_amount, src.gr_quantity, src.quantity_variance, src.discount_available, src.invoice_processing_days, src.days_gr_to_invoice, src.invoice_count, src.is_credit_memo, src.is_po_referenced, src.is_blocked, src.is_first_pass, src.is_three_way_match, src.is_maverick, src.is_touchless, src.company_code_key, src.local_currency_code, src.group_currency_code, src.exchange_rate_to_group, src.invoice_amount_group, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_supplier_invoice' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN vendor_company_code_key = -1 THEN 1 ELSE 0 END) AS vendor_company_code_key_unmatched, SUM(CASE WHEN porg_key = -1 THEN 1 ELSE 0 END) AS porg_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN company_code_key = -1 THEN 1 ELSE 0 END) AS company_code_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')
