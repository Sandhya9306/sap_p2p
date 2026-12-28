-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_company_code
-- MAGIC **Which legal entity books the spend, with its country and currency**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per company code (company_code) |
-- MAGIC | Match key | company_code + src_client |
-- MAGIC | Surrogate key | company_code_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 6 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | company_code_master |
-- MAGIC | Columns still NULL (rule to confirm) | city, chart_of_accounts, fiscal_year_variant |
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

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_company_code') (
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

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_company_code')
SELECT company_code_key, company_code_primary_key, company_code, company_name, country_code, local_currency_code, city, chart_of_accounts, fiscal_year_variant, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_company_code: One row per company code (company_code)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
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

-- COMMAND ----------

-- Safety stop: never merge an empty source (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_company_code')) > 0, 'Source for dim_company_code is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_company_code') AS src
ON tgt.company_code <=> src.company_code AND tgt.src_client <=> src.src_client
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
WHEN NOT MATCHED THEN INSERT (company_code_key, company_code_primary_key, company_code, company_name, country_code, local_currency_code, city, chart_of_accounts, fiscal_year_variant, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.company_code_key, src.company_code_primary_key, src.company_code, src.company_name, src.country_code, src.local_currency_code, src.city, src.chart_of_accounts, src.fiscal_year_variant, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.company_code_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_company_code' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN company_code_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_company_code')
