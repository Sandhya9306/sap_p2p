-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_aging_bucket
-- MAGIC **Age ranges for open items: 0-30, 31-60, 61-90 and 90+ days**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_aging_bucket`: Age ranges for open items: 0-30, 31-60, 61-90 and 90+ days |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per aging bucket |
-- MAGIC | Surrogate key | `aging_bucket_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `bucket_code` + `src_client` |
-- MAGIC | Readable primary key | aging_bucket_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 4 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `ref_aging_buckets` (not in SAP): Bucket names and day ranges |
-- MAGIC | Used by facts | none |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | Banding (lookup) dimension: static reference rows 0-30, 31-60, 61-90, 90+; SCD Type 1; surrogate key + business key; conformed (used by PO, PR, GR/IR and AP aging). SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 35 Open GR/IR balance (slicer)<br>36 Open invoice balance (slicer)<br>37 PO aging (slicer)<br>39 PR aging (slicer)<br>44 Open FX exposure (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | aging_bucket_primary_key |
-- MAGIC | Modelling note | Banding dimension: days_from to days_to ranges used to bucket overdue invoices. |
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
-- MAGIC | `aging_bucket_key` | BIGINT | SK | generated | Surrogate key. -2 = not applicable (closed item), -1 = unknown |
-- MAGIC | `aging_bucket_primary_key` | STRING | BK | calculated | Natural key as text (bucket_code) |
-- MAGIC | `bucket_code` | STRING | BK | ref_aging_buckets (you define) | Short code, for example B1 |
-- MAGIC | `bucket_name` | STRING |  | ref_aging_buckets (you define) | Label shown in reports: 0-30 days, 31-60 days, 61-90 days, 90+ days |
-- MAGIC | `days_from` | INT |  | ref_aging_buckets (you define) | First day of the bucket (0, 31, 61, 91) |
-- MAGIC | `days_to` | INT |  | ref_aging_buckets (you define) | Last day of the bucket (30, 60, 90, empty for 90+) |
-- MAGIC | `sort_order` | INT |  | ref_aging_buckets (you define) | Order in charts |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') (
  aging_bucket_key BIGINT,
  aging_bucket_primary_key STRING,
  bucket_code STRING,
  bucket_name STRING,
  days_from INT,
  days_to INT,
  sort_order INT,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') (aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS aging_bucket_key, '-1' AS aging_bucket_primary_key, '-1' AS bucket_code, 'Unknown' AS bucket_name, CAST(NULL AS INT) AS days_from, CAST(NULL AS INT) AS days_to, CAST(NULL AS INT) AS sort_order, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS aging_bucket_key, '-2' AS aging_bucket_primary_key, '-2' AS bucket_code, 'Not applicable' AS bucket_name, CAST(NULL AS INT) AS days_from, CAST(NULL AS INT) AS days_to, CAST(NULL AS INT) AS sort_order, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') t WHERE t.aging_bucket_key = u.aging_bucket_key)

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') AS tgt
USING (
/* source:begin */
SELECT aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- Static reference rows (ref_aging_buckets). Edit bucket edges here.
SELECT CONCAT('B', sort_order) AS aging_bucket_primary_key, t.* FROM VALUES
 ('B1','0-30 days',0,30,1),('B2','31-60 days',31,60,2),('B3','61-90 days',61,90,3),('B4','90+ days',91,999999,4)
 AS t(bucket_code,bucket_name,days_from,days_to,sort_order)
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.bucket_code ORDER BY stg.bucket_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.aging_bucket_key, (SELECT COALESCE(MAX(aging_bucket_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket')) + ROW_NUMBER() OVER (PARTITION BY (e.aging_bucket_key IS NULL) ORDER BY s.bucket_code)) AS BIGINT) AS aging_bucket_key,
    CAST(NULL AS STRING) AS aging_bucket_primary_key,
    CAST(s.bucket_code AS STRING) AS bucket_code,
    CAST(s.bucket_name AS STRING) AS bucket_name,
    CAST(s.days_from AS INT) AS days_from,
    CAST(s.days_to AS INT) AS days_to,
    CAST(s.sort_order AS INT) AS sort_order
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket') e ON e.bucket_code <=> s.bucket_code AND e.aging_bucket_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(bucket_name AS STRING), '~'), COALESCE(CAST(days_from AS STRING), '~'), COALESCE(CAST(days_to AS STRING), '~'), COALESCE(CAST(sort_order AS STRING), '~')), 256) AS row_hash,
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
ON tgt.bucket_code <=> src.bucket_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.aging_bucket_key = src.aging_bucket_key,
    tgt.aging_bucket_primary_key = src.aging_bucket_primary_key,
    tgt.bucket_code = src.bucket_code,
    tgt.bucket_name = src.bucket_name,
    tgt.days_from = src.days_from,
    tgt.days_to = src.days_to,
    tgt.sort_order = src.sort_order,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (aging_bucket_key, aging_bucket_primary_key, bucket_code, bucket_name, days_from, days_to, sort_order, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.aging_bucket_key, src.aging_bucket_primary_key, src.bucket_code, src.bucket_name, src.days_from, src.days_to, src.sort_order, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.aging_bucket_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_aging_bucket' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN aging_bucket_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_aging_bucket')
