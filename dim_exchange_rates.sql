-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_exchange_rates
-- MAGIC **Average currency rates for conversion**
-- MAGIC
-- MAGIC | | |
-- MAGIC |---|---|
-- MAGIC | Type | Dimension (SCD type 1) |
-- MAGIC | Grain | One row per client + rate type + from currency + to currency + date |
-- MAGIC | Match key | client, rate_type, from_currency, to_currency, exchange_rate_date + src_client |
-- MAGIC | Surrogate key | none |
-- MAGIC | Hash key | `row_hash` = `exchange_rate_hkey` = SHA-256 of the 5-column business key; a row is updated only when the rate or a factor changes |
-- MAGIC | Silver sources | currency_exchange_rates |
-- MAGIC -- MAGIC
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates') (
  exchange_rate_hkey BINARY,
  client STRING,
  rate_type STRING,
  from_currency STRING,
  to_currency STRING,
  exchange_rate_date DATE,
  exchange_rate DECIMAL(38,18),
  from_factor DECIMAL(38,18),
  to_factor DECIMAL(38,18),
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_system STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage')

-- COMMAND ----------

-- Staging table: holds the rows built from Silver for this run (you can query it to see exactly what will be merged)
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_exchange_rates') (
  exchange_rate_hkey BINARY,
  client STRING,
  rate_type STRING,
  from_currency STRING,
  to_currency STRING,
  exchange_rate_date DATE,
  exchange_rate DECIMAL(38,18),
  from_factor DECIMAL(38,18),
  to_factor DECIMAL(38,18),
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_system STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT OVERWRITE IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_exchange_rates')
SELECT exchange_rate_hkey, client, rate_type, from_currency, to_currency, exchange_rate_date, exchange_rate, from_factor, to_factor, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_exchange_rates: One row per client + rate type + from currency + to currency + date
-- Generated draft from the KPI-to-Gold explorer. Columns marked TODO need a business rule (see config/gold_config.json).
WITH base AS (
  SELECT
    b.client AS client,
    b.rate_type AS rate_type,
    b.from_currency AS from_currency,
    b.to_currency AS to_currency,
    b.exchange_rate_date AS exchange_rate_date,
    b.exchange_rate AS exchange_rate,
    b.from_factor AS from_factor,
    b.to_factor AS to_factor
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.currency_exchange_rates') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.* FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.client, stg.rate_type, stg.from_currency, stg.to_currency, stg.exchange_rate_date ORDER BY stg.client) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    unhex(sha2(concat_ws('||', COALESCE(CAST(s.client AS STRING), '~'), COALESCE(CAST(s.rate_type AS STRING), '~'), COALESCE(CAST(s.from_currency AS STRING), '~'), COALESCE(CAST(s.to_currency AS STRING), '~'), COALESCE(CAST(s.exchange_rate_date AS STRING), '~')), 256)) AS exchange_rate_hkey,
    CAST(s.client AS STRING) AS client,
    CAST(s.rate_type AS STRING) AS rate_type,
    CAST(s.from_currency AS STRING) AS from_currency,
    CAST(s.to_currency AS STRING) AS to_currency,
    CAST(s.exchange_rate_date AS DATE) AS exchange_rate_date,
    CAST(s.exchange_rate AS DECIMAL(38,18)) AS exchange_rate,
    CAST(s.from_factor AS DECIMAL(38,18)) AS from_factor,
    CAST(s.to_factor AS DECIMAL(38,18)) AS to_factor
  FROM dedup s
  

)
SELECT final.*,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_exchange_rates')) > 0, 'Source for dim_exchange_rates is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates') AS tgt
USING IDENTIFIER(:catalog || '.' || :gold_schema || '_stage.dim_exchange_rates') AS src
ON tgt.client <=> src.client AND tgt.rate_type <=> src.rate_type AND tgt.from_currency <=> src.from_currency AND tgt.to_currency <=> src.to_currency AND tgt.exchange_rate_date <=> src.exchange_rate_date AND tgt.src_client <=> src.src_client
WHEN MATCHED AND (NOT (tgt.exchange_rate <=> src.exchange_rate AND tgt.from_factor <=> src.from_factor AND tgt.to_factor <=> src.to_factor) OR tgt.is_deleted) THEN UPDATE SET
    tgt.exchange_rate_hkey = src.exchange_rate_hkey,
    tgt.client = src.client,
    tgt.rate_type = src.rate_type,
    tgt.from_currency = src.from_currency,
    tgt.to_currency = src.to_currency,
    tgt.exchange_rate_date = src.exchange_rate_date,
    tgt.exchange_rate = src.exchange_rate,
    tgt.from_factor = src.from_factor,
    tgt.to_factor = src.to_factor,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_system = src.src_system,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
WHEN NOT MATCHED THEN INSERT (exchange_rate_hkey, client, rate_type, from_currency, to_currency, exchange_rate_date, exchange_rate, from_factor, to_factor, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, src_client, is_deleted)
  VALUES (src.exchange_rate_hkey, src.client, src.rate_type, src.from_currency, src.to_currency, src.exchange_rate_date, src.exchange_rate, src.from_factor, src.to_factor, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_system, src.src_client, src.is_deleted)
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_exchange_rates' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates')
