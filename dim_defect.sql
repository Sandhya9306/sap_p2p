-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_defect
-- MAGIC **What went wrong (quality defect codes)**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_defect`: What went wrong (quality defect codes) |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per catalog type + defect catalog group + defect catalog code |
-- MAGIC | Surrogate key | `defect_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `defect_catalog_type` + `defect_catalog_group_cd` + `defect_catalog_cd` + `src_client` |
-- MAGIC | Readable primary key | defect_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 7 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `quality_notification_defect` (QMFE): Defect group, code, location and defect type per notification item<br>`cause_catalog_lookup` (QPCT): English text of the defect code and the defect location<br>`defect_catalog_lookup` (QPCT / QPGT (confirm)): Catalog key used to match the text (composite join) |
-- MAGIC | Used by facts | none |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 9 Supplier PPM (slicer)<br>11 Quality issue closure rate (slicer)<br>29 Total notifications (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | defect_catalog_type, defect_code, error_type_cd, error_type_desc |
-- MAGIC | Modelling note | Catalog look-up dimension shared by the quality facts. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
-- MAGIC 3. builds the rows from Silver inside the MERGE source query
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
-- MAGIC | `defect_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key |
-- MAGIC | `defect_primary_key` | STRING | BK | calculated / QMFE.FEGRP : FECOD (confirm) | Natural key as text: defect catalog group and code |
-- MAGIC | `defect_catalog_type` | STRING | BK | catalog / QPCD.KATALOGART (confirm) | Catalog type (defect or cause catalog); part of the key |
-- MAGIC | `defect_catalog_group_cd` | STRING | BK | quality_notification_defect (QMFE) / QMFE.FEGRP | Defect code group |
-- MAGIC | `defect_catalog_cd` | STRING | BK | quality_notification_defect (QMFE) / QMFE.FECOD | Defect code |
-- MAGIC | `defect_code` | STRING |  | calculated / FEGRP + FECOD (confirm) | Readable combined defect code |
-- MAGIC | `defect_description` | STRING |  | cause_catalog_lookup (QPCT) / QPCT.KURZTEXT, language E | Defect description; 'No Description' when unmatched |
-- MAGIC | `defect_location_group_cd` | STRING |  | quality_notification_defect (QMFE) / QMFE.OTGRP | Defect location group |
-- MAGIC | `defect_location_cd` | STRING |  | quality_notification_defect (QMFE) / QMFE.OTEIL | Defect location code |
-- MAGIC | `defect_location_catalog_name` | STRING |  | cause_catalog_lookup (QPCT) / QPCT.KURZTEXT, language E | Name of the defect location |
-- MAGIC | `error_type_cd` | STRING |  | quality_notification_defect (QMFE) / defect_type_code (confirm SAP field) | Error type code: H or S |
-- MAGIC | `error_type_desc` | STRING |  | calculated / CASE on error type | H = Hard Error, S = Soft Error, otherwise NULL |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') (
  defect_key BIGINT,
  defect_primary_key STRING,
  defect_catalog_type STRING,
  defect_catalog_group_cd STRING,
  defect_catalog_cd STRING,
  defect_code STRING,
  defect_description STRING,
  defect_location_group_cd STRING,
  defect_location_cd STRING,
  defect_location_catalog_name STRING,
  error_type_cd STRING,
  error_type_desc STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') (defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS defect_key, '-1' AS defect_primary_key, '-1' AS defect_catalog_type, '-1' AS defect_catalog_group_cd, '-1' AS defect_catalog_cd, 'Unknown' AS defect_code, 'Unknown' AS defect_description, 'Unknown' AS defect_location_group_cd, 'Unknown' AS defect_location_cd, 'Unknown' AS defect_location_catalog_name, 'Unknown' AS error_type_cd, 'Unknown' AS error_type_desc, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS defect_key, '-2' AS defect_primary_key, '-2' AS defect_catalog_type, '-2' AS defect_catalog_group_cd, '-2' AS defect_catalog_cd, 'Not applicable' AS defect_code, 'Not applicable' AS defect_description, 'Not applicable' AS defect_location_group_cd, 'Not applicable' AS defect_location_cd, 'Not applicable' AS defect_location_catalog_name, 'Not applicable' AS error_type_cd, 'Not applicable' AS error_type_desc, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') t WHERE t.defect_key = u.defect_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_defect')) > 0, 'Silver source quality_notification_defect for dim_defect is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') AS tgt
USING (
/* source:begin */
SELECT defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_defect: One row per catalog type + defect catalog group + defect catalog code
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): defect_catalog_type, defect_code, error_type_cd, error_type_desc
WITH base AS (
  SELECT
    b.defect_catalog_group_code AS defect_catalog_group_cd,
    b.damage_code AS defect_catalog_cd,
    s1.short_text AS defect_description,
    b.defect_location_group_code AS defect_location_group_cd,
    b.defect_location_code AS defect_location_cd,
    s1.short_text AS defect_location_catalog_name
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.quality_notification_defect') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cause_catalog_lookup') t) x WHERE x._rn = 1) s1 ON b.client_code = s1.client_code
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  NULL AS defect_catalog_type,
  NULL AS defect_code,
  NULL AS error_type_cd,
  NULL AS error_type_desc,
  CONCAT_WS(':', defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd) AS defect_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.defect_catalog_type, stg.defect_catalog_group_cd, stg.defect_catalog_cd ORDER BY stg.defect_catalog_type) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.defect_key, (SELECT COALESCE(MAX(defect_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect')) + ROW_NUMBER() OVER (PARTITION BY (e.defect_key IS NULL) ORDER BY s.defect_catalog_type, s.defect_catalog_group_cd, s.defect_catalog_cd)) AS BIGINT) AS defect_key,
    CAST(s.defect_primary_key AS STRING) AS defect_primary_key,
    CAST(s.defect_catalog_type AS STRING) AS defect_catalog_type,
    CAST(s.defect_catalog_group_cd AS STRING) AS defect_catalog_group_cd,
    CAST(s.defect_catalog_cd AS STRING) AS defect_catalog_cd,
    CAST(s.defect_code AS STRING) AS defect_code,
    CAST(s.defect_description AS STRING) AS defect_description,
    CAST(s.defect_location_group_cd AS STRING) AS defect_location_group_cd,
    CAST(s.defect_location_cd AS STRING) AS defect_location_cd,
    CAST(s.defect_location_catalog_name AS STRING) AS defect_location_catalog_name,
    CAST(s.error_type_cd AS STRING) AS error_type_cd,
    CAST(s.error_type_desc AS STRING) AS error_type_desc
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect') e ON e.defect_catalog_type <=> s.defect_catalog_type AND e.defect_catalog_group_cd <=> s.defect_catalog_group_cd AND e.defect_catalog_cd <=> s.defect_catalog_cd AND e.defect_key > 0
),
hashed AS (
  SELECT final.*,
    sha2(concat_ws('||', COALESCE(CAST(defect_code AS STRING), '~'), COALESCE(CAST(defect_description AS STRING), '~'), COALESCE(CAST(defect_location_group_cd AS STRING), '~'), COALESCE(CAST(defect_location_cd AS STRING), '~'), COALESCE(CAST(defect_location_catalog_name AS STRING), '~'), COALESCE(CAST(error_type_cd AS STRING), '~'), COALESCE(CAST(error_type_desc AS STRING), '~')), 256) AS row_hash
  FROM final
)
SELECT hashed.*,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp,
  current_timestamp() AS dw_update_timestamp,
  CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted
FROM hashed
) x
/* source:end */
) AS src
ON tgt.defect_catalog_type <=> src.defect_catalog_type AND tgt.defect_catalog_group_cd <=> src.defect_catalog_group_cd AND tgt.defect_catalog_cd <=> src.defect_catalog_cd AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.defect_key = src.defect_key,
    tgt.defect_primary_key = src.defect_primary_key,
    tgt.defect_catalog_type = src.defect_catalog_type,
    tgt.defect_catalog_group_cd = src.defect_catalog_group_cd,
    tgt.defect_catalog_cd = src.defect_catalog_cd,
    tgt.defect_code = src.defect_code,
    tgt.defect_description = src.defect_description,
    tgt.defect_location_group_cd = src.defect_location_group_cd,
    tgt.defect_location_cd = src.defect_location_cd,
    tgt.defect_location_catalog_name = src.defect_location_catalog_name,
    tgt.error_type_cd = src.error_type_cd,
    tgt.error_type_desc = src.error_type_desc,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (defect_key, defect_primary_key, defect_catalog_type, defect_catalog_group_cd, defect_catalog_cd, defect_code, defect_description, defect_location_group_cd, defect_location_cd, defect_location_catalog_name, error_type_cd, error_type_desc, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.defect_key, src.defect_primary_key, src.defect_catalog_type, src.defect_catalog_group_cd, src.defect_catalog_cd, src.defect_code, src.defect_description, src.defect_location_group_cd, src.defect_location_cd, src.defect_location_catalog_name, src.error_type_cd, src.error_type_desc, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.defect_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_defect' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN defect_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_defect')
