-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_vendor
-- MAGIC **Who we buy from**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per vendor (vendor_code) |
-- MAGIC | Match key | vendor_code + src_client |
-- MAGIC | Surrogate key | vendor_key |
-- MAGIC | Hash key | `row_hash` = SHA-256 of 13 columns; a row is updated only when the hash changes |
-- MAGIC | Silver sources | vendor_master, vendor_status_list |
-- MAGIC | Columns still NULL (rule to confirm) | vendor_status, probation_start_date, is_scorecard_vendor |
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
  src_client STRING
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor') (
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
  src_client STRING
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') (vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS vendor_key, '-1' AS vendor_primary_key, '-1' AS vendor_code, 'Unknown' AS vendor_name, 'Unknown' AS vendor_name2, 'Unknown' AS country_code, 'Unknown' AS region, 'Unknown' AS city, 'Unknown' AS account_group, 'Unknown' AS tax_number_1, 'Unknown' AS customer_number, CAST(NULL AS BOOLEAN) AS is_blocked, false AS is_deleted, CAST(NULL AS DATE) AS certification_valid_date, 'Unknown' AS vendor_status, CAST(NULL AS DATE) AS probation_start_date, 'Unknown' AS is_scorecard_vendor, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client UNION ALL SELECT CAST(-2 AS BIGINT) AS vendor_key, '-2' AS vendor_primary_key, '-2' AS vendor_code, 'Not applicable' AS vendor_name, 'Not applicable' AS vendor_name2, 'Not applicable' AS country_code, 'Not applicable' AS region, 'Not applicable' AS city, 'Not applicable' AS account_group, 'Not applicable' AS tax_number_1, 'Not applicable' AS customer_number, CAST(NULL AS BOOLEAN) AS is_blocked, false AS is_deleted, CAST(NULL AS DATE) AS certification_valid_date, 'Not applicable' AS vendor_status, CAST(NULL AS DATE) AS probation_start_date, 'Not applicable' AS is_scorecard_vendor, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') t WHERE t.vendor_key = u.vendor_key)

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor')
SELECT vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client
FROM (
WITH stg AS (
-- dim_vendor: One row per vendor (vendor_code)
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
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
    CAST(COALESCE(e.vendor_key, (SELECT COALESCE(MAX(vendor_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor')) + ROW_NUMBER() OVER (PARTITION BY (e.vendor_key IS NULL) ORDER BY s.vendor_code)) AS BIGINT) AS vendor_key,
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
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') e ON e.vendor_code <=> s.vendor_code AND e.vendor_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(vendor_name AS STRING), '~'), COALESCE(CAST(vendor_name2 AS STRING), '~'), COALESCE(CAST(country_code AS STRING), '~'), COALESCE(CAST(region AS STRING), '~'), COALESCE(CAST(city AS STRING), '~'), COALESCE(CAST(account_group AS STRING), '~'), COALESCE(CAST(tax_number_1 AS STRING), '~'), COALESCE(CAST(customer_number AS STRING), '~'), COALESCE(CAST(is_blocked AS STRING), '~'), COALESCE(CAST(certification_valid_date AS STRING), '~'), COALESCE(CAST(vendor_status AS STRING), '~'), COALESCE(CAST(probation_start_date AS STRING), '~'), COALESCE(CAST(is_scorecard_vendor AS STRING), '~')), 256) AS row_hash,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor')) > 0, 'Source for dim_vendor is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_vendor') AS src
ON tgt.vendor_code <=> src.vendor_code AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.vendor_key = src.vendor_key,
    tgt.vendor_primary_key = src.vendor_primary_key,
    tgt.vendor_code = src.vendor_code,
    tgt.vendor_name = src.vendor_name,
    tgt.vendor_name2 = src.vendor_name2,
    tgt.country_code = src.country_code,
    tgt.region = src.region,
    tgt.city = src.city,
    tgt.account_group = src.account_group,
    tgt.tax_number_1 = src.tax_number_1,
    tgt.customer_number = src.customer_number,
    tgt.is_blocked = src.is_blocked,
    tgt.is_deleted = src.is_deleted,
    tgt.certification_valid_date = src.certification_valid_date,
    tgt.vendor_status = src.vendor_status,
    tgt.probation_start_date = src.probation_start_date,
    tgt.is_scorecard_vendor = src.is_scorecard_vendor,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client
WHEN NOT MATCHED THEN INSERT (vendor_key, vendor_primary_key, vendor_code, vendor_name, vendor_name2, country_code, region, city, account_group, tax_number_1, customer_number, is_blocked, is_deleted, certification_valid_date, vendor_status, probation_start_date, is_scorecard_vendor, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client)
  VALUES (src.vendor_key, src.vendor_primary_key, src.vendor_code, src.vendor_name, src.vendor_name2, src.country_code, src.region, src.city, src.account_group, src.tax_number_1, src.customer_number, src.is_blocked, src.is_deleted, src.certification_valid_date, src.vendor_status, src.probation_start_date, src.is_scorecard_vendor, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.vendor_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_vendor' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN vendor_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_vendor')
