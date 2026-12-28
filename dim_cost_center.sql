-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_cost_center
-- MAGIC **Which cost center the purchase is charged to**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_cost_center`: Which cost center the purchase is charged to |
-- MAGIC | Object type | Dimension, SCD Type 3 |
-- MAGIC | Grain | One row per controlling area + cost center (cost_center) |
-- MAGIC | Surrogate key | `cost_center_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `cost_center` + `controlling_area` + `src_client` |
-- MAGIC | Readable primary key | cost_center_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 7 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `cost_center_master` (CSKS): Cost center, controlling area, company code, owner, validity<br>`cost_center_text` (CSKT): Cost center name<br>`po_account_assignment` (EKKN): Cost center on the PO line |
-- MAGIC | Used by facts | `fact_po_order_line` |
-- MAGIC | SCD type | Type 3 (previous value): the row is overwritten, but the previous value of the tracked attribute is kept in a second column. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 3 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 3 (previous value kept in a second column); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. |
-- MAGIC | KPIs served | 33 Total spend (slicer)<br>34 Top-10 supplier share (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | previous_responsible_person, responsible_person_changed_date |
-- MAGIC | History columns | `previous_responsible_person` (value before the last change of `responsible_person`), `responsible_person_changed_date` (date of that change) |
-- MAGIC | Modelling note | Dimension joined to the PO line through its main account assignment. |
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
-- MAGIC | MATCHED, changed | key found and `row_hash` differs, or the row was soft-deleted | Update the row and keep the old `responsible_person` in `previous_responsible_person`; `dw_insert_timestamp` never changes, `dw_update_timestamp` and `dw_batch_id` are set |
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
-- MAGIC | `cost_center_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Starts at 1. |
-- MAGIC | `cost_center_primary_key` | STRING | BK | calculated / KOKRS + KOSTL | Natural key as text (controlling_area:cost_center) |
-- MAGIC | `cost_center` | STRING | BK | cost_center_master (CSKS) / CSKS.KOSTL | Cost center |
-- MAGIC | `controlling_area` | STRING | BK | cost_center_master (CSKS) / CSKS.KOKRS | Controlling area |
-- MAGIC | `cost_center_name` | STRING |  | cost_center_text (CSKT) / CSKT.KTEXT | Cost center name |
-- MAGIC | `company_code` | STRING |  | cost_center_master (CSKS) / CSKS.BUKRS | Company code of the cost center |
-- MAGIC | `responsible_person` | STRING |  | cost_center_master (CSKS) / CSKS.VERAK | Person responsible |
-- MAGIC | `cost_center_category` | STRING |  | cost_center_master (CSKS) / CSKS.KOSAR | Cost center category |
-- MAGIC | `hierarchy_group` | STRING |  | cost_center_master (CSKS) / CSKS.KHINR | Standard hierarchy group |
-- MAGIC | `valid_from` | DATE |  | cost_center_master (CSKS) / CSKS.DATAB | Valid from |
-- MAGIC | `valid_to` | DATE |  | cost_center_master (CSKS) / CSKS.DATBI | Valid to |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') (
  cost_center_key BIGINT,
  cost_center_primary_key STRING,
  cost_center STRING,
  controlling_area STRING,
  cost_center_name STRING,
  company_code STRING,
  responsible_person STRING,
  cost_center_category STRING,
  hierarchy_group STRING,
  valid_from DATE,
  valid_to DATE,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN,
  previous_responsible_person STRING,
  responsible_person_changed_date DATE
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') (cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, previous_responsible_person, responsible_person_changed_date)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS cost_center_key, '-1' AS cost_center_primary_key, '-1' AS cost_center, '-1' AS controlling_area, 'Unknown' AS cost_center_name, 'Unknown' AS company_code, 'Unknown' AS responsible_person, 'Unknown' AS cost_center_category, 'Unknown' AS hierarchy_group, CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_to, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, CAST(NULL AS STRING) AS previous_responsible_person, CAST(NULL AS DATE) AS responsible_person_changed_date UNION ALL SELECT CAST(-2 AS BIGINT) AS cost_center_key, '-2' AS cost_center_primary_key, '-2' AS cost_center, '-2' AS controlling_area, 'Not applicable' AS cost_center_name, 'Not applicable' AS company_code, 'Not applicable' AS responsible_person, 'Not applicable' AS cost_center_category, 'Not applicable' AS hierarchy_group, CAST(NULL AS DATE) AS valid_from, CAST(NULL AS DATE) AS valid_to, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, CAST(NULL AS STRING) AS previous_responsible_person, CAST(NULL AS DATE) AS responsible_person_changed_date) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') t WHERE t.cost_center_key = u.cost_center_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cost_center_master')) > 0, 'Silver source cost_center_master for dim_cost_center is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- SCD Type 3: when responsible_person changes, the old value moves to previous_responsible_person and responsible_person_changed_date records the date
MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') AS tgt
USING (
/* source:begin */
SELECT cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, CAST(NULL AS STRING) AS previous_responsible_person, CAST(NULL AS DATE) AS responsible_person_changed_date
FROM (
WITH stg AS (
-- dim_cost_center: One row per controlling area + cost center (cost_center)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
WITH base AS (
  SELECT
    b.cost_center AS cost_center,
    b.controlling_area AS controlling_area,
    s1.cost_center_short_name AS cost_center_name,
    b.company_code AS company_code,
    b.person_responsible AS responsible_person,
    b.cost_center_category AS cost_center_category,
    b.cost_center_hierarchy_group AS hierarchy_group,
    b.valid_from_date AS valid_from,
    b.valid_to_date AS valid_to
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cost_center_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, controlling_area, cost_center, valid_to_date ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.cost_center_text') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.controlling_area = s1.controlling_area AND b.cost_center = s1.cost_center AND b.valid_to_date = s1.valid_to_date
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', cost_center, controlling_area) AS cost_center_primary_key
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.cost_center, stg.controlling_area ORDER BY stg.cost_center) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.cost_center_key, (SELECT COALESCE(MAX(cost_center_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center')) + ROW_NUMBER() OVER (PARTITION BY (e.cost_center_key IS NULL) ORDER BY s.cost_center, s.controlling_area)) AS BIGINT) AS cost_center_key,
    CAST(s.cost_center_primary_key AS STRING) AS cost_center_primary_key,
    CAST(s.cost_center AS STRING) AS cost_center,
    CAST(s.controlling_area AS STRING) AS controlling_area,
    CAST(s.cost_center_name AS STRING) AS cost_center_name,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.responsible_person AS STRING) AS responsible_person,
    CAST(s.cost_center_category AS STRING) AS cost_center_category,
    CAST(s.hierarchy_group AS STRING) AS hierarchy_group,
    CAST(s.valid_from AS DATE) AS valid_from,
    CAST(s.valid_to AS DATE) AS valid_to
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center') e ON e.cost_center <=> s.cost_center AND e.controlling_area <=> s.controlling_area AND e.cost_center_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(cost_center_name AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(responsible_person AS STRING), '~'), COALESCE(CAST(cost_center_category AS STRING), '~'), COALESCE(CAST(hierarchy_group AS STRING), '~'), COALESCE(CAST(valid_from AS STRING), '~'), COALESCE(CAST(valid_to AS STRING), '~')), 256) AS row_hash,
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
ON tgt.cost_center <=> src.cost_center AND tgt.controlling_area <=> src.controlling_area AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.previous_responsible_person = CASE WHEN NOT (tgt.responsible_person <=> src.responsible_person) THEN tgt.responsible_person ELSE tgt.previous_responsible_person END,
    tgt.responsible_person_changed_date = CASE WHEN NOT (tgt.responsible_person <=> src.responsible_person) THEN CAST(src.dw_update_timestamp AS DATE) ELSE tgt.responsible_person_changed_date END,
    tgt.cost_center_key = src.cost_center_key,
    tgt.cost_center_primary_key = src.cost_center_primary_key,
    tgt.cost_center = src.cost_center,
    tgt.controlling_area = src.controlling_area,
    tgt.cost_center_name = src.cost_center_name,
    tgt.company_code = src.company_code,
    tgt.responsible_person = src.responsible_person,
    tgt.cost_center_category = src.cost_center_category,
    tgt.hierarchy_group = src.hierarchy_group,
    tgt.valid_from = src.valid_from,
    tgt.valid_to = src.valid_to,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (cost_center_key, cost_center_primary_key, cost_center, controlling_area, cost_center_name, company_code, responsible_person, cost_center_category, hierarchy_group, valid_from, valid_to, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, previous_responsible_person, responsible_person_changed_date)
  VALUES (src.cost_center_key, src.cost_center_primary_key, src.cost_center, src.controlling_area, src.cost_center_name, src.company_code, src.responsible_person, src.cost_center_category, src.hierarchy_group, src.valid_from, src.valid_to, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted, src.previous_responsible_person, src.responsible_person_changed_date)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.cost_center_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_cost_center' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN cost_center_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_cost_center')
