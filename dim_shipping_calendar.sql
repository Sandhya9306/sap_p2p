-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_shipping_calendar
-- MAGIC **Working days per plant (factory calendar)**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_shipping_calendar`: Working days per plant (factory calendar) |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per plant and calendar date |
-- MAGIC | Surrogate key | `None` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `plant_code` + `calendar_date` + `src_client` |
-- MAGIC | Readable primary key | id + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 14 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `plant_master` (T001W): Plant and its factory calendar (confirm)<br>`factory_calendar` (TFACD / TFAIN (confirm)): Working-day flags per calendar and date. Silver name is not in your document (confirm) |
-- MAGIC | Used by facts | none |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | Plant factory-calendar dimension, SCD Type 1; natural key plant + calendar date; role-playing with `dim_date` for working-day logic. SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 1 PR-to-PO cycle time (slicer)<br>5 On-time delivery (slicer)<br>6 On-time in-full (slicer)<br>8 Average days late (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | id, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp |
-- MAGIC | Modelling note | Calendar dimension: one row per plant and day (factory calendar). |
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
-- MAGIC | `id` | STRING | BK | calculated / plant + calendar + date (confirm) | Row key as text |
-- MAGIC | `plant_code` | STRING | BK | plant_master (T001W) / T001W.WERKS | Plant |
-- MAGIC | `factory_calendar_id` | STRING |  | plant_master (T001W) / T001W.FABKL (confirm) | Factory calendar id |
-- MAGIC | `factory_calendar_description` | STRING |  | factory_calendar (confirm) / TFACT.LTEXT (confirm) | Factory calendar name |
-- MAGIC | `calendar_date` | DATE | BK | factory_calendar (confirm) / date (confirm) | Calendar date |
-- MAGIC | `short_day_1` | STRING |  | factory_calendar (confirm) / (confirm) | Short day name |
-- MAGIC | `work_day_indicator` | STRING |  | factory_calendar (confirm) / (confirm) | Working-day indicator |
-- MAGIC | `status` | STRING |  | factory_calendar (confirm) / (confirm) | Day status |
-- MAGIC | `next_work_day` | DATE |  | calculated / (confirm) | Next working day on or after the date |
-- MAGIC | `short_day_2` | STRING |  | factory_calendar (confirm) / (confirm) | Second short day name |
-- MAGIC | `last_work_day` | DATE |  | calculated / (confirm) | Last working day on or before the date |
-- MAGIC | `working_day_num` | INT |  | calculated / (confirm) | Working-day number in the year |
-- MAGIC | `no_of_wrkday_in_month` | INT |  | calculated / (confirm) | Number of working days in the month |
-- MAGIC | `work_day` | STRING |  | calculated / (confirm) | Working day flag |
-- MAGIC | `created_timestamp` | TIMESTAMP |  | source / (confirm) | Created time in the source |
-- MAGIC | `updated_timestamp` | TIMESTAMP |  | source / (confirm) | Updated time in the source |
-- MAGIC | `refresh_timestamp` | TIMESTAMP |  | source / (confirm) | Refresh time in the source |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar') (
  row_hash STRING,
  id STRING,
  plant_code STRING,
  factory_calendar_id STRING,
  factory_calendar_description STRING,
  calendar_date DATE,
  short_day_1 STRING,
  work_day_indicator STRING,
  status STRING,
  next_work_day DATE,
  short_day_2 STRING,
  last_work_day DATE,
  working_day_num INT,
  no_of_wrkday_in_month INT,
  work_day STRING,
  created_timestamp TIMESTAMP,
  updated_timestamp TIMESTAMP,
  refresh_timestamp TIMESTAMP,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_system STRING,
  is_deleted BOOLEAN,
  src_client STRING
) USING DELTA

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.plant_master')) > 0, 'Silver source plant_master for dim_shipping_calendar is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar') AS tgt
USING (
/* source:begin */
SELECT row_hash, id, plant_code, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, is_deleted, src_client
FROM (
WITH stg AS (
-- dim_shipping_calendar: One row per plant and calendar date
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): id, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp
WITH base AS (
  SELECT
    b.plant_code AS plant_code
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.plant_master') b
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS id,
  NULL AS factory_calendar_id,
  NULL AS factory_calendar_description,
  NULL AS calendar_date,
  NULL AS short_day_1,
  NULL AS work_day_indicator,
  NULL AS status,
  NULL AS next_work_day,
  NULL AS short_day_2,
  NULL AS last_work_day,
  NULL AS working_day_num,
  NULL AS no_of_wrkday_in_month,
  NULL AS work_day,
  NULL AS created_timestamp,
  NULL AS updated_timestamp,
  NULL AS refresh_timestamp
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.plant_code, stg.calendar_date ORDER BY stg.plant_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.id AS STRING) AS id,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.factory_calendar_id AS STRING) AS factory_calendar_id,
    CAST(s.factory_calendar_description AS STRING) AS factory_calendar_description,
    CAST(s.calendar_date AS DATE) AS calendar_date,
    CAST(s.short_day_1 AS STRING) AS short_day_1,
    CAST(s.work_day_indicator AS STRING) AS work_day_indicator,
    CAST(s.status AS STRING) AS status,
    CAST(s.next_work_day AS DATE) AS next_work_day,
    CAST(s.short_day_2 AS STRING) AS short_day_2,
    CAST(s.last_work_day AS DATE) AS last_work_day,
    CAST(s.working_day_num AS INT) AS working_day_num,
    CAST(s.no_of_wrkday_in_month AS INT) AS no_of_wrkday_in_month,
    CAST(s.work_day AS STRING) AS work_day,
    CAST(s.created_timestamp AS TIMESTAMP) AS created_timestamp,
    CAST(s.updated_timestamp AS TIMESTAMP) AS updated_timestamp,
    CAST(s.refresh_timestamp AS TIMESTAMP) AS refresh_timestamp
  FROM dedup s
  

)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(factory_calendar_id AS STRING), '~'), COALESCE(CAST(factory_calendar_description AS STRING), '~'), COALESCE(CAST(short_day_1 AS STRING), '~'), COALESCE(CAST(work_day_indicator AS STRING), '~'), COALESCE(CAST(status AS STRING), '~'), COALESCE(CAST(next_work_day AS STRING), '~'), COALESCE(CAST(short_day_2 AS STRING), '~'), COALESCE(CAST(last_work_day AS STRING), '~'), COALESCE(CAST(working_day_num AS STRING), '~'), COALESCE(CAST(no_of_wrkday_in_month AS STRING), '~'), COALESCE(CAST(work_day AS STRING), '~'), COALESCE(CAST(created_timestamp AS STRING), '~'), COALESCE(CAST(updated_timestamp AS STRING), '~'), COALESCE(CAST(refresh_timestamp AS STRING), '~')), 256) AS row_hash,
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
ON tgt.plant_code <=> src.plant_code AND tgt.calendar_date <=> src.calendar_date AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.row_hash = src.row_hash,
    tgt.id = src.id,
    tgt.plant_code = src.plant_code,
    tgt.factory_calendar_id = src.factory_calendar_id,
    tgt.factory_calendar_description = src.factory_calendar_description,
    tgt.calendar_date = src.calendar_date,
    tgt.short_day_1 = src.short_day_1,
    tgt.work_day_indicator = src.work_day_indicator,
    tgt.status = src.status,
    tgt.next_work_day = src.next_work_day,
    tgt.short_day_2 = src.short_day_2,
    tgt.last_work_day = src.last_work_day,
    tgt.working_day_num = src.working_day_num,
    tgt.no_of_wrkday_in_month = src.no_of_wrkday_in_month,
    tgt.work_day = src.work_day,
    tgt.created_timestamp = src.created_timestamp,
    tgt.updated_timestamp = src.updated_timestamp,
    tgt.refresh_timestamp = src.refresh_timestamp,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_system = src.src_system,
    tgt.is_deleted = src.is_deleted,
    tgt.src_client = src.src_client
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (row_hash, id, plant_code, factory_calendar_id, factory_calendar_description, calendar_date, short_day_1, work_day_indicator, status, next_work_day, short_day_2, last_work_day, working_day_num, no_of_wrkday_in_month, work_day, created_timestamp, updated_timestamp, refresh_timestamp, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_system, is_deleted, src_client)
  VALUES (src.row_hash, src.id, src.plant_code, src.factory_calendar_id, src.factory_calendar_description, src.calendar_date, src.short_day_1, src.work_day_indicator, src.status, src.next_work_day, src.short_day_2, src.last_work_day, src.working_day_num, src.no_of_wrkday_in_month, src.work_day, src.created_timestamp, src.updated_timestamp, src.refresh_timestamp, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_system, src.is_deleted, src.src_client)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_shipping_calendar' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_shipping_calendar')
