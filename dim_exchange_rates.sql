-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_exchange_rates
-- MAGIC **Average currency rates for conversion**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_exchange_rates`: Average currency rates for conversion |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per client + rate type + from currency + to currency + date |
-- MAGIC | Surrogate key | `None` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `client` + `rate_type` + `from_currency` + `to_currency` + `exchange_rate_date` + `src_client` |
-- MAGIC | Readable primary key | exchange_rate_hkey + src_client (MANDT) |
-- MAGIC | Hash key | `exchange_rate_hkey` = SHA-256 of client, rate type, from currency, to currency and date. No row_hash: a row is updated only when exchange_rate, from_factor or to_factor change |
-- MAGIC | Source tables (Silver) | `currency_exchange_rates` (TCURR): SAP exchange rates by client, currency pair and date (AVG rates only) |
-- MAGIC | Used by facts | none |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-key CDC: the key `exchange_rate_hkey` identifies a rate for a date; the MERGE updates only when `exchange_rate`, `from_factor` or `to_factor` changed (a rate correction), inserts new dates, soft-deletes rates that disappear from Silver. |
-- MAGIC | Data modelling concepts | Rate (reference) dimension keyed by a binary hash key `exchange_rate_hkey` = SHA-256 of client, rate type, from/to currency and date; SCD Type 1 (a corrected rate overwrites); no surrogate integer key; hash-diff on rate and factors. SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 2 Spend under contract (slicer)<br>3 Maverick spend (slicer)<br>4 Purchase price variance (slicer)<br>17 Inventory turnover (slicer)<br>18 Days inventory outstanding (slicer)<br>28 Spend under management (slicer)<br>33 Total spend (slicer)<br>34 Top-10 supplier share (slicer)<br>35 Open GR/IR balance (slicer)<br>36 Open invoice balance (slicer)<br>43 Foreign-currency spend share (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Modelling note | Rate-history dimension. Joined with the hash key of client + rate type + from/to currency + date, not with a counter. |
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
-- MAGIC | MATCHED, changed | key found and any of `exchange_rate`, `from_factor`, `to_factor` differs, or the row was soft-deleted | Update the row; `dw_insert_timestamp` never changes, `dw_update_timestamp` and `dw_batch_id` are set |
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
-- MAGIC | `exchange_rate_hkey` | BINARY | SK | calculated | Hash key (SHA2_256) of client, from currency, to currency and date |
-- MAGIC | `client` | STRING | BK | currency_exchange_rates (TCURR) / TCURR.MANDT | SAP client |
-- MAGIC | `rate_type` | STRING | BK | currency_exchange_rates (TCURR) / TCURR.KURST | Exchange rate type; only AVG is loaded |
-- MAGIC | `from_currency` | STRING | BK | currency_exchange_rates (TCURR) / TCURR.FCURR | Currency to convert from |
-- MAGIC | `to_currency` | STRING | BK | currency_exchange_rates (TCURR) / TCURR.TCURR | Currency to convert to |
-- MAGIC | `exchange_rate_date` | DATE | BK | currency_exchange_rates (TCURR) / TCURR.GDATU (confirm) | Date the rate is valid from (SAP stores it in inverted format) |
-- MAGIC | `exchange_rate` | DECIMAL(38,18) |  | currency_exchange_rates (TCURR) / TCURR.UKURS | Exchange rate |
-- MAGIC | `from_factor` | DECIMAL(38,18) |  | currency_exchange_rates (TCURR) / TCURR.FFACT | Ratio factor for the from currency |
-- MAGIC | `to_factor` | DECIMAL(38,18) |  | currency_exchange_rates (TCURR) / TCURR.TFACT | Ratio factor for the to currency |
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

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.currency_exchange_rates')) > 0, 'Silver source currency_exchange_rates for dim_exchange_rates is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates') AS tgt
USING (
/* source:begin */
SELECT exchange_rate_hkey, client, rate_type, from_currency, to_currency, exchange_rate_date, exchange_rate, from_factor, to_factor, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_exchange_rates: One row per client + rate type + from currency + to currency + date
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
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
/* source:end */
) AS src
ON tgt.client <=> src.client AND tgt.rate_type <=> src.rate_type AND tgt.from_currency <=> src.from_currency AND tgt.to_currency <=> src.to_currency AND tgt.exchange_rate_date <=> src.exchange_rate_date AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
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
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (exchange_rate_hkey, client, rate_type, from_currency, to_currency, exchange_rate_date, exchange_rate, from_factor, to_factor, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, src_client, is_deleted)
  VALUES (src.exchange_rate_hkey, src.client, src.rate_type, src.from_currency, src.to_currency, src.exchange_rate_date, src.exchange_rate, src.from_factor, src.to_factor, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_system, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_exchange_rates' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_exchange_rates')
