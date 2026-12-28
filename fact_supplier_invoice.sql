-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_supplier_invoice
-- MAGIC **Supplier invoice lines, matched to PO and goods receipt**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Fact |
-- MAGIC | Grain | One row per supplier invoice line (RSEG: invoice document + fiscal year + line) |
-- MAGIC | Match key | invoice_line_primary_key + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 63 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | supplier_invoice_header, supplier_invoice_item, purchase_order_line_item, purchase_order_header, po_history, payment_terms, dim_exchange_rates (currency conversion), fact_po_order_line (PO line link and PO creation date) |
-- MAGIC | Columns still NULL (rule to confirm) | invoice_amount_local, invoice_unit_price, quantity_variance, discount_available, invoice_count, is_credit_memo, is_first_pass, is_three_way_match, is_touchless, local_currency_code, due_date |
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
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_supplier_invoice') (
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
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_supplier_invoice')
SELECT invoice_line_primary_key, invoice_document_number, fiscal_year, invoice_line_no, vendor_key, vendor_company_code_key, porg_key, plant_key, material_key, po_line_primary_key, invoice_date_key, posting_date_key, due_date_key, entry_date_key, material_plant_key, invoice_date, posting_date, entry_date, baseline_date, due_date, first_goods_receipt_date, po_creation_date, vendor_code, company_code, plant_code, porg_code, po_number, po_line_number, gr_document_number, gr_document_year, material_number, invoice_reference, document_type, invoice_status_code, currency_code, payment_term_code, tax_code, block_reason_code, payment_block_code, entered_by, transaction_code, invoice_quantity, invoice_uom, invoice_amount, tax_amount, invoice_amount_local, invoice_unit_price, po_net_price, price_variance_amount, gr_quantity, quantity_variance, discount_available, invoice_processing_days, days_gr_to_invoice, invoice_count, is_credit_memo, is_po_referenced, is_blocked, is_first_pass, is_three_way_match, is_maverick, is_touchless, company_code_key, local_currency_code, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_supplier_invoice: One row per supplier invoice line (RSEG: invoice document + fiscal year + line)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
-- TODO columns (emitted as NULL until the rule is confirmed): due_date, invoice_amount_local, invoice_unit_price, quantity_variance, discount_available, invoice_count, is_credit_memo, is_first_pass, is_three_way_match, is_touchless, local_currency_code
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
    s4.quantity AS gr_quantity
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.supplier_invoice_header') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY document_number, fiscal_year ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.supplier_invoice_item') t) x WHERE x._rn = 1) s1 ON b.document_number = s1.document_number AND b.fiscal_year = s1.fiscal_year
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_line_item') t) x WHERE x._rn = 1) s2 ON b.client = s2.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.purchase_order_header') t) x WHERE x._rn = 1) s3 ON b.client = s3.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, fiscal_year ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.po_history') t) x WHERE x._rn = 1) s4 ON b.client = s4.client AND b.fiscal_year = s4.fiscal_year
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  CONCAT(invoice_document_number, ':', fiscal_year, ':', invoice_line_no) AS invoice_line_primary_key,
  CONCAT_WS(':', invoice_document_number, fiscal_year, invoice_line_no) AS po_line_primary_key,
  COALESCE(CAST(date_format(invoice_date,'yyyyMMdd') AS INT),0) AS invoice_date_key,
  COALESCE(CAST(date_format(posting_date,'yyyyMMdd') AS INT),0) AS posting_date_key,
  COALESCE(CAST(date_format(entry_date,'yyyyMMdd') AS INT),0) AS entry_date_key,
  NULL AS due_date,
  NULL AS invoice_amount_local,
  NULL AS invoice_unit_price,
  (invoice_unit_price - po_net_price) * invoice_quantity AS price_variance_amount,
  NULL AS quantity_variance,
  NULL AS discount_available,
  datediff(posting_date, invoice_date) AS invoice_processing_days,
  datediff(posting_date, first_goods_receipt_date) AS days_gr_to_invoice,
  NULL AS invoice_count,
  NULL AS is_credit_memo,
  CASE WHEN NULLIF(TRIM(po_number), '') IS NOT NULL THEN 1 ELSE 0 END AS is_po_referenced,
  CASE WHEN NULLIF(TRIM(block_reason_code), '') IS NOT NULL THEN 1 ELSE 0 END AS is_blocked,
  NULL AS is_first_pass,
  NULL AS is_three_way_match,
  CASE WHEN is_po_referenced = 0 OR po_creation_date > invoice_date THEN 1 ELSE 0 END AS is_maverick,
  NULL AS is_touchless,
  NULL AS local_currency_code,
  COALESCE(CAST(date_format(due_date,'yyyyMMdd') AS INT),0) AS due_date_key
FROM base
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
    CAST(s.local_currency_code AS STRING) AS local_currency_code
  FROM dedup s
  
LEFT JOIN (SELECT MIN(vendor_key) AS _fk, vendor_code AS _d_vendor_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') WHERE NOT is_deleted GROUP BY vendor_code) f4 ON s.vendor_code <=> f4._d_vendor_code  LEFT JOIN (SELECT MIN(vendor_company_code_key) AS _fk, vendor_code AS _d_vendor_code, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_company_code') WHERE NOT is_deleted GROUP BY vendor_code, company_code) f5 ON s.vendor_code <=> f5._d_vendor_code AND s.company_code <=> f5._d_company_code  LEFT JOIN (SELECT MIN(vendor_porg_key) AS _fk, vendor_code AS _d_vendor_code, porg_code AS _d_porg_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor_porg') WHERE NOT is_deleted GROUP BY vendor_code, porg_code) f6 ON s.vendor_code <=> f6._d_vendor_code AND s.porg_code <=> f6._d_porg_code  LEFT JOIN (SELECT MIN(plant_key) AS _fk, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_plant') WHERE NOT is_deleted GROUP BY plant_code) f7 ON s.plant_code <=> f7._d_plant_code  LEFT JOIN (SELECT MIN(material_key) AS _fk, material_number AS _d_material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE NOT is_deleted GROUP BY material_number) f8 ON s.material_number <=> f8._d_material_number  LEFT JOIN (SELECT MIN(material_plant_key) AS _fk, material_number AS _d_material_number, plant_code AS _d_plant_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material_plant') WHERE NOT is_deleted GROUP BY material_number, plant_code) f14 ON s.material_number <=> f14._d_material_number AND s.plant_code <=> f14._d_plant_code  LEFT JOIN (SELECT MIN(company_code_key) AS _fk, company_code AS _d_company_code FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') WHERE NOT is_deleted GROUP BY company_code) f62 ON s.company_code <=> f62._d_company_code
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(invoice_document_number AS STRING), '~'), COALESCE(CAST(fiscal_year AS STRING), '~'), COALESCE(CAST(invoice_line_no AS STRING), '~'), COALESCE(CAST(vendor_key AS STRING), '~'), COALESCE(CAST(vendor_company_code_key AS STRING), '~'), COALESCE(CAST(porg_key AS STRING), '~'), COALESCE(CAST(plant_key AS STRING), '~'), COALESCE(CAST(material_key AS STRING), '~'), COALESCE(CAST(po_line_primary_key AS STRING), '~'), COALESCE(CAST(invoice_date_key AS STRING), '~'), COALESCE(CAST(posting_date_key AS STRING), '~'), COALESCE(CAST(due_date_key AS STRING), '~'), COALESCE(CAST(entry_date_key AS STRING), '~'), COALESCE(CAST(material_plant_key AS STRING), '~'), COALESCE(CAST(invoice_date AS STRING), '~'), COALESCE(CAST(posting_date AS STRING), '~'), COALESCE(CAST(entry_date AS STRING), '~'), COALESCE(CAST(baseline_date AS STRING), '~'), COALESCE(CAST(due_date AS STRING), '~'), COALESCE(CAST(first_goods_receipt_date AS STRING), '~'), COALESCE(CAST(po_creation_date AS STRING), '~'), COALESCE(CAST(vendor_code AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(plant_code AS STRING), '~'), COALESCE(CAST(porg_code AS STRING), '~'), COALESCE(CAST(po_number AS STRING), '~'), COALESCE(CAST(po_line_number AS STRING), '~'), COALESCE(CAST(gr_document_number AS STRING), '~'), COALESCE(CAST(gr_document_year AS STRING), '~'), COALESCE(CAST(material_number AS STRING), '~'), COALESCE(CAST(invoice_reference AS STRING), '~'), COALESCE(CAST(document_type AS STRING), '~'), COALESCE(CAST(invoice_status_code AS STRING), '~'), COALESCE(CAST(currency_code AS STRING), '~'), COALESCE(CAST(payment_term_code AS STRING), '~'), COALESCE(CAST(tax_code AS STRING), '~'), COALESCE(CAST(block_reason_code AS STRING), '~'), COALESCE(CAST(payment_block_code AS STRING), '~'), COALESCE(CAST(entered_by AS STRING), '~'), COALESCE(CAST(transaction_code AS STRING), '~'), COALESCE(CAST(invoice_quantity AS STRING), '~'), COALESCE(CAST(invoice_uom AS STRING), '~'), COALESCE(CAST(invoice_amount AS STRING), '~'), COALESCE(CAST(tax_amount AS STRING), '~'), COALESCE(CAST(invoice_amount_local AS STRING), '~'), COALESCE(CAST(invoice_unit_price AS STRING), '~'), COALESCE(CAST(po_net_price AS STRING), '~'), COALESCE(CAST(price_variance_amount AS STRING), '~'), COALESCE(CAST(gr_quantity AS STRING), '~'), COALESCE(CAST(quantity_variance AS STRING), '~'), COALESCE(CAST(discount_available AS STRING), '~'), COALESCE(CAST(invoice_processing_days AS STRING), '~'), COALESCE(CAST(days_gr_to_invoice AS STRING), '~'), COALESCE(CAST(invoice_count AS STRING), '~'), COALESCE(CAST(is_credit_memo AS STRING), '~'), COALESCE(CAST(is_po_referenced AS STRING), '~'), COALESCE(CAST(is_blocked AS STRING), '~'), COALESCE(CAST(is_first_pass AS STRING), '~'), COALESCE(CAST(is_three_way_match AS STRING), '~'), COALESCE(CAST(is_maverick AS STRING), '~'), COALESCE(CAST(is_touchless AS STRING), '~'), COALESCE(CAST(company_code_key AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_supplier_invoice')) > 0, 'Source for fact_supplier_invoice is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.fact_supplier_invoice') AS src
ON tgt.invoice_line_primary_key <=> src.invoice_line_primary_key AND tgt.src_client <=> src.src_client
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
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (invoice_line_primary_key, invoice_document_number, fiscal_year, invoice_line_no, vendor_key, vendor_company_code_key, porg_key, plant_key, material_key, po_line_primary_key, invoice_date_key, posting_date_key, due_date_key, entry_date_key, material_plant_key, invoice_date, posting_date, entry_date, baseline_date, due_date, first_goods_receipt_date, po_creation_date, vendor_code, company_code, plant_code, porg_code, po_number, po_line_number, gr_document_number, gr_document_year, material_number, invoice_reference, document_type, invoice_status_code, currency_code, payment_term_code, tax_code, block_reason_code, payment_block_code, entered_by, transaction_code, invoice_quantity, invoice_uom, invoice_amount, tax_amount, invoice_amount_local, invoice_unit_price, po_net_price, price_variance_amount, gr_quantity, quantity_variance, discount_available, invoice_processing_days, days_gr_to_invoice, invoice_count, is_credit_memo, is_po_referenced, is_blocked, is_first_pass, is_three_way_match, is_maverick, is_touchless, company_code_key, local_currency_code, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.invoice_line_primary_key, src.invoice_document_number, src.fiscal_year, src.invoice_line_no, src.vendor_key, src.vendor_company_code_key, src.porg_key, src.plant_key, src.material_key, src.po_line_primary_key, src.invoice_date_key, src.posting_date_key, src.due_date_key, src.entry_date_key, src.material_plant_key, src.invoice_date, src.posting_date, src.entry_date, src.baseline_date, src.due_date, src.first_goods_receipt_date, src.po_creation_date, src.vendor_code, src.company_code, src.plant_code, src.porg_code, src.po_number, src.po_line_number, src.gr_document_number, src.gr_document_year, src.material_number, src.invoice_reference, src.document_type, src.invoice_status_code, src.currency_code, src.payment_term_code, src.tax_code, src.block_reason_code, src.payment_block_code, src.entered_by, src.transaction_code, src.invoice_quantity, src.invoice_uom, src.invoice_amount, src.tax_amount, src.invoice_amount_local, src.invoice_unit_price, src.po_net_price, src.price_variance_amount, src.gr_quantity, src.quantity_variance, src.discount_available, src.invoice_processing_days, src.days_gr_to_invoice, src.invoice_count, src.is_credit_memo, src.is_po_referenced, src.is_blocked, src.is_first_pass, src.is_three_way_match, src.is_maverick, src.is_touchless, src.company_code_key, src.local_currency_code, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_supplier_invoice' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')
-- COMMAND ----------
-- Rows whose dimension was not found (key = -1). A high number means the dimension is missing rows or the lookup column is empty.
SELECT SUM(CASE WHEN vendor_key = -1 THEN 1 ELSE 0 END) AS vendor_key_unmatched, SUM(CASE WHEN vendor_company_code_key = -1 THEN 1 ELSE 0 END) AS vendor_company_code_key_unmatched, SUM(CASE WHEN porg_key = -1 THEN 1 ELSE 0 END) AS porg_key_unmatched, SUM(CASE WHEN plant_key = -1 THEN 1 ELSE 0 END) AS plant_key_unmatched, SUM(CASE WHEN material_key = -1 THEN 1 ELSE 0 END) AS material_key_unmatched, SUM(CASE WHEN material_plant_key = -1 THEN 1 ELSE 0 END) AS material_plant_key_unmatched, SUM(CASE WHEN company_code_key = -1 THEN 1 ELSE 0 END) AS company_code_key_unmatched
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_supplier_invoice')
