-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_company_code
-- MAGIC **Which legal entity books the spend, with its country and currency**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_company_code`: Which legal entity books the spend, with its country and currency |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per company code (company_code) |
-- MAGIC | Surrogate key | `company_code_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `company_code` + `src_client` |
-- MAGIC | Readable primary key | company_code_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 6 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `company_code_master` (T001): Company name, country, currency |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_supplier_invoice`, `fact_ap_payment` |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 3 facts). |
-- MAGIC | KPIs served | 33 Total spend (slicer)<br>34 Top-10 supplier share (slicer)<br>35 Open GR/IR balance (slicer)<br>36 Open invoice balance (slicer)<br>43 Foreign-currency spend share (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | city, chart_of_accounts, fiscal_year_variant |
-- MAGIC | Modelling note | Conformed dimension: the same company code row is used by every fact that carries a company. |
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
-- MAGIC | `company_code_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Starts at 1. |
-- MAGIC | `company_code_primary_key` | STRING | BK | calculated / BUKRS | Natural key as text (company_code) |
-- MAGIC | `company_code` | STRING | BK | company_code_master (T001) / T001.BUKRS | Company code |
-- MAGIC | `company_name` | STRING |  | company_code_master (T001) / T001.BUTXT | Company name |
-- MAGIC | `country_code` | STRING |  | company_code_master (T001) / T001.LAND1 | Country of the company code (used by the country filter) |
-- MAGIC | `local_currency_code` | STRING |  | company_code_master (T001) / T001.WAERS | Company (local) currency, for example INR or USD |
-- MAGIC | `city` | STRING |  | company_code_master (T001) / T001.ORT01 | City |
-- MAGIC | `chart_of_accounts` | STRING |  | company_code_master (T001) / T001.KTOPL | Chart of accounts |
-- MAGIC | `fiscal_year_variant` | STRING |  | company_code_master (T001) / T001.PERIV | Fiscal year variant |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') (
  company_code_key BIGINT,
  company_code_primary_key STRING,
  company_code STRING,
  company_name STRING,
  country_code STRING,
  local_currency_code STRING,
  city STRING,
  chart_of_accounts STRING,
  fiscal_year_variant STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') (company_code_key, company_code_primary_key, company_code, company_name, country_code, local_currency_code, city, chart_of_accounts, fiscal_year_variant, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS company_code_key, '-1' AS company_code_primary_key, '-1' AS company_code, 'Unknown' AS company_name, 'Unknown' AS country_code, 'Unknown' AS local_currency_code, 'Unknown' AS city, 'Unknown' AS chart_of_accounts, 'Unknown' AS fiscal_year_variant, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS company_code_key, '-2' AS company_code_primary_key, '-2' AS company_code, 'Not applicable' AS company_name, 'Not applicable' AS country_code, 'Not applicable' AS local_currency_code, 'Not applicable' AS city, 'Not applicable' AS chart_of_accounts, 'Not applicable' AS fiscal_year_variant, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') t WHERE t.company_code_key = u.company_code_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master')) > 0, 'Silver source company_code_master for dim_company_code is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') AS tgt
USING (
/* source:begin */
SELECT company_code_key, company_code_primary_key, company_code, company_name, country_code, local_currency_code, city, chart_of_accounts, fiscal_year_variant, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_company_code: One row per company code (company_code)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): city, chart_of_accounts, fiscal_year_variant
WITH base AS (
  SELECT
    b.company_code AS company_code,
    b.company_name AS company_name,
    b.company_country_code AS country_code,
    b.company_currency_code AS local_currency_code
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', company_code) AS company_code_primary_key,
  NULL AS city,
  NULL AS chart_of_accounts,
  NULL AS fiscal_year_variant
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.company_code ORDER BY stg.company_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.company_code_key, (SELECT COALESCE(MAX(company_code_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code')) + ROW_NUMBER() OVER (PARTITION BY (e.company_code_key IS NULL) ORDER BY s.company_code)) AS BIGINT) AS company_code_key,
    CAST(s.company_code_primary_key AS STRING) AS company_code_primary_key,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.company_name AS STRING) AS company_name,
    CAST(s.country_code AS STRING) AS country_code,
    CAST(s.local_currency_code AS STRING) AS local_currency_code,
    CAST(s.city AS STRING) AS city,
    CAST(s.chart_of_accounts AS STRING) AS chart_of_accounts,
    CAST(s.fiscal_year_variant AS STRING) AS fiscal_year_variant
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') e ON e.company_code <=> s.company_code AND e.company_code_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(company_name AS STRING), '~'), COALESCE(CAST(country_code AS STRING), '~'), COALESCE(CAST(local_currency_code AS STRING), '~'), COALESCE(CAST(city AS STRING), '~'), COALESCE(CAST(chart_of_accounts AS STRING), '~'), COALESCE(CAST(fiscal_year_variant AS STRING), '~')), 256) AS row_hash,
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
ON tgt.company_code <=> src.company_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.company_code_key = src.company_code_key,
    tgt.company_code_primary_key = src.company_code_primary_key,
    tgt.company_code = src.company_code,
    tgt.company_name = src.company_name,
    tgt.country_code = src.country_code,
    tgt.local_currency_code = src.local_currency_code,
    tgt.city = src.city,
    tgt.chart_of_accounts = src.chart_of_accounts,
    tgt.fiscal_year_variant = src.fiscal_year_variant,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (company_code_key, company_code_primary_key, company_code, company_name, country_code, local_currency_code, city, chart_of_accounts, fiscal_year_variant, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.company_code_key, src.company_code_primary_key, src.company_code, src.company_name, src.country_code, src.local_currency_code, src.city, src.chart_of_accounts, src.fiscal_year_variant, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.company_code_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_company_code' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN company_code_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code')
