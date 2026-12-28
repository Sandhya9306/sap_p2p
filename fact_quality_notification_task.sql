-- Databricks notebook source
-- MAGIC %md
-- MAGIC # fact_quality_notification_task
-- MAGIC **Tasks on quality notifications**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `fact_quality_notification_task`: Tasks on quality notifications |
-- MAGIC | Object type | Fact: Transaction fact (task) |
-- MAGIC | Grain | One row per notification task (notification_id + task_line_no) |
-- MAGIC | Surrogate key | none. The fact row is identified by its primary key `task_primary_key` + `src_client`. Dimension keys are looked up at load time; -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `task_primary_key` + `src_client` |
-- MAGIC | Readable primary key | task_primary_key = notification_id:task_line_no + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 22 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `quality_notification_task` (QMSM): Base table: one row per task<br>`cause_catalog_lookup` (QPCT): English task code text (language E)<br>`fact_quality_notification (parent notification type and plant)` (gold table): Gold table the fact also reads |
-- MAGIC | Dimension keys (foreign keys) | none |
-- MAGIC | Degenerate dimensions | `notification_id`, `task_line_no`: document numbers kept on the fact, no dimension table |
-- MAGIC | Measures | 0 numeric measure columns (quantities and values) |
-- MAGIC | History | SCD does not apply to a fact. Row is updated in place when its hash changes (Type 1 behaviour); late dimension changes are handled by the dimension (point-in-time key lookup). |
-- MAGIC | CDC (change data capture) | Watermark CDC with overlap, then hash-diff. `load_mode = incremental`: only Silver rows with `dwh_update_date >= MAX(dw_update_timestamp) - overlap_days` (default 3 days, catches late changes) are read; `full`: all current Silver rows. The MERGE compares `row_hash`: different = update, key missing = insert, same = no action. In a full run a key that left Silver is soft-deleted (`is_deleted = true`); an incremental run never deletes. |
-- MAGIC | Data modelling concepts | Transaction fact (task); atomic (lowest) grain; additive measures; dimension surrogate keys looked up at load time (-1 = Unknown, late-arriving dimension rows are fixed on the next run); role-playing date keys on `dim_date`; degenerate dimensions (document numbers kept on the fact); conformed dimensions shared with the other facts; `is_*` flag columns as factless indicators; idempotent MERGE on the primary key; hash key `row_hash`. |
-- MAGIC | KPIs fed | 11 Quality issue closure rate (supporting)<br>12 Average response time (supporting) |
-- MAGIC | Columns still NULL (rule to confirm) | notification_type_code, material_plant_code, notification_completion_date, task_long_text_indicator, created_date |
-- MAGIC | Fact behaviour | One row per task of a quality notification. |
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
-- MAGIC | `notification_id` | STRING | Keys | quality_notification_task / QMNUM | Notification number. notification_id |
-- MAGIC | `task_line_no` | STRING | Keys | quality_notification_task / MANUM | Task item number. task_line_no |
-- MAGIC | `task_primary_key` | STRING | Keys | gold | Derived in gold: task primary key. Business key concatenation |
-- MAGIC | `notification_type_code` | STRING | Codes and text | fact_quality_notification (gold) / QMART | Notification type. Carried over from parent notification |
-- MAGIC | `material_plant_code` | STRING | Codes and text | fact_quality_notification (gold) / MATNR + WERKS | Material and plant. Carried over from parent notification |
-- MAGIC | `notification_completion_date` | TIMESTAMP | Dates | quality_notification_task / QMDAB | Notification completion date. notification_completion_date |
-- MAGIC | `task_catalog_type_code` | STRING | Codes and text | quality_notification_task / MNKAT | Task catalog type. task_catalog_type_code |
-- MAGIC | `task_code_group` | STRING | Codes and text | quality_notification_task / MNGRP | Task code group. task_code_group |
-- MAGIC | `task_code` | STRING | Codes and text | quality_notification_task / MNCOD | Task code. task_code |
-- MAGIC | `task_code_text` | STRING | Codes and text | cause_catalog_lookup / QPCT-KURZTEXT | Task code text. Catalog text for task_code (QPCT) |
-- MAGIC | `task_text` | STRING | Codes and text | quality_notification_task / MATXT | Task text. task_text |
-- MAGIC | `task_long_text_indicator` | STRING | Codes and text | quality_notification_task / LTXA1 | Long text indicator. task_long_text_indicator |
-- MAGIC | `object_number` | STRING | Codes and text | quality_notification_task / OBJNR | Object number. object_number |
-- MAGIC | `created_by` | STRING | Codes and text | quality_notification_task / ERNAM | Created by. created_by |
-- MAGIC | `created_date` | DATE | Dates | quality_notification_task / QMDAT / ERDAT | Created date. created_date |
-- MAGIC | `changed_by` | STRING | Codes and text | quality_notification_task / AENAM | Changed by. changed_by |
-- MAGIC | `changed_date` | DATE | Dates | quality_notification_task / AEDAT | Changed date. changed_date |
-- MAGIC | `planned_start_date` | DATE | Dates | quality_notification_task / PSTUR | Planned start. planned_start_date |
-- MAGIC | `planned_finish_date` | DATE | Dates | quality_notification_task / PETUR | Planned finish. planned_finish_date |
-- MAGIC | `completed_by` | STRING | Codes and text | quality_notification_task / ERLNAM | Completed by. completed_by |
-- MAGIC | `completed_date` | DATE | Dates | quality_notification_task / ERLDAT | Completed date. completed_date |
-- MAGIC | `person_responsible` | STRING | Codes and text | quality_notification_task / PARNR | Person responsible. person_responsible |
-- MAGIC | `task_count` | INT | Measures and counts | calculated in gold | 1 per task |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification_task') (
  notification_id STRING,
  task_line_no STRING,
  task_primary_key STRING,
  notification_type_code STRING,
  material_plant_code STRING,
  notification_completion_date TIMESTAMP,
  task_catalog_type_code STRING,
  task_code_group STRING,
  task_code STRING,
  task_code_text STRING,
  task_text STRING,
  task_long_text_indicator STRING,
  object_number STRING,
  created_by STRING,
  created_date DATE,
  changed_by STRING,
  changed_date DATE,
  planned_start_date DATE,
  planned_finish_date DATE,
  completed_by STRING,
  completed_date DATE,
  person_responsible STRING,
  task_count INT,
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
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_task')) > 0, 'Silver source quality_notification_task for fact_quality_notification_task is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification_task') AS tgt
USING (
/* source:begin */
SELECT notification_id, task_line_no, task_primary_key, notification_type_code, material_plant_code, notification_completion_date, task_catalog_type_code, task_code_group, task_code, task_code_text, task_text, task_long_text_indicator, object_number, created_by, created_date, changed_by, changed_date, planned_start_date, planned_finish_date, completed_by, completed_date, person_responsible, task_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- fact_quality_notification_task: One row per notification task (notification_id + task_line_no)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): notification_type_code, material_plant_code, notification_completion_date, task_long_text_indicator, created_date
WITH base AS (
  SELECT
    b.notification_number AS notification_id,
    b.task_line_number AS task_line_no,
    b.task_catalog_type_code AS task_catalog_type_code,
    b.task_code_group AS task_code_group,
    b.task_code AS task_code,
    s1.short_text AS task_code_text,
    b.task_text AS task_text,
    b.object_number AS object_number,
    b.created_by_user AS created_by,
    b.changed_by_user AS changed_by,
    b.changed_on_date AS changed_date,
    b.planned_start_date AS planned_start_date,
    b.planned_finish_date AS planned_finish_date,
    b.completed_by_user AS completed_by,
    b.completed_on_date AS completed_date,
    b.person_responsible_number AS person_responsible
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_task') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cause_catalog_lookup') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code
  WHERE COALESCE(b.is_deleted,false) = false AND (:load_mode = 'full' OR b.dwh_update_date >= date_sub(COALESCE((SELECT MAX(dw_update_timestamp) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification_task')), TIMESTAMP'1900-01-01'), CAST(:overlap_days AS INT)))
)
SELECT base.*,
  CONCAT_WS(':', notification_id, task_line_no) AS task_primary_key,
  NULL AS notification_type_code,
  NULL AS material_plant_code,
  NULL AS notification_completion_date,
  NULL AS task_long_text_indicator,
  NULL AS created_date,
  1 AS task_count
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.task_primary_key ORDER BY stg.task_primary_key) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.notification_id AS STRING) AS notification_id,
    CAST(s.task_line_no AS STRING) AS task_line_no,
    CAST(s.task_primary_key AS STRING) AS task_primary_key,
    CAST(s.notification_type_code AS STRING) AS notification_type_code,
    CAST(s.material_plant_code AS STRING) AS material_plant_code,
    CAST(s.notification_completion_date AS TIMESTAMP) AS notification_completion_date,
    CAST(s.task_catalog_type_code AS STRING) AS task_catalog_type_code,
    CAST(s.task_code_group AS STRING) AS task_code_group,
    CAST(s.task_code AS STRING) AS task_code,
    CAST(s.task_code_text AS STRING) AS task_code_text,
    CAST(s.task_text AS STRING) AS task_text,
    CAST(s.task_long_text_indicator AS STRING) AS task_long_text_indicator,
    CAST(s.object_number AS STRING) AS object_number,
    CAST(s.created_by AS STRING) AS created_by,
    CAST(s.created_date AS DATE) AS created_date,
    CAST(s.changed_by AS STRING) AS changed_by,
    CAST(s.changed_date AS DATE) AS changed_date,
    CAST(s.planned_start_date AS DATE) AS planned_start_date,
    CAST(s.planned_finish_date AS DATE) AS planned_finish_date,
    CAST(s.completed_by AS STRING) AS completed_by,
    CAST(s.completed_date AS DATE) AS completed_date,
    CAST(s.person_responsible AS STRING) AS person_responsible,
    CAST(s.task_count AS INT) AS task_count
  FROM dedup s
  

)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(notification_id AS STRING), '~'), COALESCE(CAST(task_line_no AS STRING), '~'), COALESCE(CAST(notification_type_code AS STRING), '~'), COALESCE(CAST(material_plant_code AS STRING), '~'), COALESCE(CAST(notification_completion_date AS STRING), '~'), COALESCE(CAST(task_catalog_type_code AS STRING), '~'), COALESCE(CAST(task_code_group AS STRING), '~'), COALESCE(CAST(task_code AS STRING), '~'), COALESCE(CAST(task_code_text AS STRING), '~'), COALESCE(CAST(task_text AS STRING), '~'), COALESCE(CAST(task_long_text_indicator AS STRING), '~'), COALESCE(CAST(object_number AS STRING), '~'), COALESCE(CAST(created_by AS STRING), '~'), COALESCE(CAST(created_date AS STRING), '~'), COALESCE(CAST(changed_by AS STRING), '~'), COALESCE(CAST(changed_date AS STRING), '~'), COALESCE(CAST(planned_start_date AS STRING), '~'), COALESCE(CAST(planned_finish_date AS STRING), '~'), COALESCE(CAST(completed_by AS STRING), '~'), COALESCE(CAST(completed_date AS STRING), '~'), COALESCE(CAST(person_responsible AS STRING), '~'), COALESCE(CAST(task_count AS STRING), '~')), 256) AS row_hash,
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
ON tgt.task_primary_key <=> src.task_primary_key AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.notification_id = src.notification_id,
    tgt.task_line_no = src.task_line_no,
    tgt.task_primary_key = src.task_primary_key,
    tgt.notification_type_code = src.notification_type_code,
    tgt.material_plant_code = src.material_plant_code,
    tgt.notification_completion_date = src.notification_completion_date,
    tgt.task_catalog_type_code = src.task_catalog_type_code,
    tgt.task_code_group = src.task_code_group,
    tgt.task_code = src.task_code,
    tgt.task_code_text = src.task_code_text,
    tgt.task_text = src.task_text,
    tgt.task_long_text_indicator = src.task_long_text_indicator,
    tgt.object_number = src.object_number,
    tgt.created_by = src.created_by,
    tgt.created_date = src.created_date,
    tgt.changed_by = src.changed_by,
    tgt.changed_date = src.changed_date,
    tgt.planned_start_date = src.planned_start_date,
    tgt.planned_finish_date = src.planned_finish_date,
    tgt.completed_by = src.completed_by,
    tgt.completed_date = src.completed_date,
    tgt.person_responsible = src.person_responsible,
    tgt.task_count = src.task_count,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (notification_id, task_line_no, task_primary_key, notification_type_code, material_plant_code, notification_completion_date, task_catalog_type_code, task_code_group, task_code, task_code_text, task_text, task_long_text_indicator, object_number, created_by, created_date, changed_by, changed_date, planned_start_date, planned_finish_date, completed_by, completed_date, person_responsible, task_count, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.notification_id, src.task_line_no, src.task_primary_key, src.notification_type_code, src.material_plant_code, src.notification_completion_date, src.task_catalog_type_code, src.task_code_group, src.task_code, src.task_code_text, src.task_text, src.task_long_text_indicator, src.object_number, src.created_by, src.created_date, src.changed_by, src.changed_date, src.planned_start_date, src.planned_finish_date, src.completed_by, src.completed_date, src.person_responsible, src.task_count, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND :load_mode = 'full' AND NOT tgt.is_deleted  THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'fact_quality_notification_task' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.fact_quality_notification_task')
