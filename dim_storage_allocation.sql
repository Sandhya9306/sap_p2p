-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_storage_allocation
-- MAGIC **Where stock sits inside the plant**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_storage_allocation`: Where stock sits inside the plant |
-- MAGIC | Object type | Dimension, SCD Type 1 |
-- MAGIC | Grain | One row per plant and storage location |
-- MAGIC | Surrogate key | `storage_allocation_key` BIGINT, assigned once as MAX(key) + ROW_NUMBER() and never reused. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `plant_code` + `storage_location_code` + `src_client` |
-- MAGIC | Readable primary key | storage_allocation_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 9 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `storage_location_master` (T001L): Storage location code and name<br>`plant_master` (T001W): Plant name, country<br>`valuation_area` (T001K): Company code<br>`company_code_master` (T001): Company name, country<br>`division_map` (manual list): Division and region |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_material_movement` |
-- MAGIC | SCD type | Type 1 (overwrite): when the row hash changes, the row is updated in place. No history is kept. |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 1 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | Storage-location dimension, SCD Type 1; surrogate key + natural key; conformed (PO line, stock, movement). SCD Type 1 (overwrite, no history); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 2 facts). |
-- MAGIC | KPIs served | 17 Inventory turnover (slicer)<br>18 Days inventory outstanding (slicer)<br>19 Stockout rate (slicer)<br>20 Slow-moving and obsolete stock (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | region, division |
-- MAGIC | Modelling note | Denormalised (star) design: plant, company and division attributes are flattened into the storage-location row. |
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
-- MAGIC | `storage_allocation_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Stable: never reassigned |
-- MAGIC | `storage_allocation_primary_key` | STRING | BK | calculated / WERKS : LGORT | Natural key as text: plant_code:storage_location_code |
-- MAGIC | `plant_code` | STRING | BK | plant_master (T001W) / T001W.WERKS | Plant |
-- MAGIC | `storage_location_code` | STRING | BK | storage_location_master (T001L) / T001L.LGORT | Storage location; NA when the plant has none |
-- MAGIC | `plant_name` | STRING |  | plant_master (T001W) / T001W.NAME1 | Plant name |
-- MAGIC | `plant_name_short` | STRING |  | plant_master (T001W) / (confirm) | Short plant name |
-- MAGIC | `country_code` | STRING |  | plant_master (T001W) / T001W.LAND1 | Country |
-- MAGIC | `region` | STRING |  | division_map (manual list) | Business region: Europe, Asia or USA |
-- MAGIC | `division` | STRING |  | division_map (manual list) | Division or site name |
-- MAGIC | `company_code` | STRING |  | valuation_area (T001K) / T001K.BUKRS | Company code of the plant |
-- MAGIC | `company_name` | STRING |  | company_code_master (T001) / T001.BUTXT | Company name |
-- MAGIC | `company_country_code` | STRING |  | company_code_master (T001) / T001.LAND1 | Company country |
-- MAGIC | `storage_location_name` | STRING |  | storage_location_master (T001L) / T001L.LGOBE | Storage location name |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') (
  storage_allocation_key BIGINT,
  storage_allocation_primary_key STRING,
  plant_code STRING,
  storage_location_code STRING,
  plant_name STRING,
  plant_name_short STRING,
  country_code STRING,
  region STRING,
  division STRING,
  company_code STRING,
  company_name STRING,
  company_country_code STRING,
  storage_location_name STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') (storage_allocation_key, storage_allocation_primary_key, plant_code, storage_location_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, storage_location_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS storage_allocation_key, '-1' AS storage_allocation_primary_key, '-1' AS plant_code, '-1' AS storage_location_code, 'Unknown' AS plant_name, 'Unknown' AS plant_name_short, 'Unknown' AS country_code, 'Unknown' AS region, 'Unknown' AS division, 'Unknown' AS company_code, 'Unknown' AS company_name, 'Unknown' AS company_country_code, 'Unknown' AS storage_location_name, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted UNION ALL SELECT CAST(-2 AS BIGINT) AS storage_allocation_key, '-2' AS storage_allocation_primary_key, '-2' AS plant_code, '-2' AS storage_location_code, 'Not applicable' AS plant_name, 'Not applicable' AS plant_name_short, 'Not applicable' AS country_code, 'Not applicable' AS region, 'Not applicable' AS division, 'Not applicable' AS company_code, 'Not applicable' AS company_name, 'Not applicable' AS company_country_code, 'Not applicable' AS storage_location_name, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') t WHERE t.storage_allocation_key = u.storage_allocation_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.storage_location_master')) > 0, 'Silver source storage_location_master for dim_storage_allocation is empty - load stopped') AS source_not_empty

-- COMMAND ----------

MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') AS tgt
USING (
/* source:begin */
SELECT storage_allocation_key, storage_allocation_primary_key, plant_code, storage_location_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, storage_location_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted
FROM (
WITH stg AS (
-- dim_storage_allocation: One row per plant and storage location
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): region, division
WITH base AS (
  SELECT
    s1.plant_code AS plant_code,
    b.storage_location_code AS storage_location_code,
    s1.plant_name AS plant_name,
    s1.plant_name_short AS plant_name_short,
    s1.country_code AS country_code,
    s2.company_code AS company_code,
    s3.company_name AS company_name,
    s3.company_country_code AS company_country_code,
    b.storage_location_name AS storage_location_name
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.storage_location_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, plant_code ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.plant_master') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.plant_code = s1.plant_code
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.valuation_area') t) x WHERE x._rn = 1) s2 ON b.client = s2.client
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.company_code_master') t) x WHERE x._rn = 1) s3 ON b.client = s3.client
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', plant_code, storage_location_code) AS storage_allocation_primary_key,
  NULL AS region,
  NULL AS division
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.plant_code, stg.storage_location_code ORDER BY stg.plant_code) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(COALESCE(e.storage_allocation_key, (SELECT COALESCE(MAX(storage_allocation_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation')) + ROW_NUMBER() OVER (PARTITION BY (e.storage_allocation_key IS NULL) ORDER BY s.plant_code, s.storage_location_code)) AS BIGINT) AS storage_allocation_key,
    CAST(s.storage_allocation_primary_key AS STRING) AS storage_allocation_primary_key,
    CAST(s.plant_code AS STRING) AS plant_code,
    CAST(s.storage_location_code AS STRING) AS storage_location_code,
    CAST(s.plant_name AS STRING) AS plant_name,
    CAST(s.plant_name_short AS STRING) AS plant_name_short,
    CAST(s.country_code AS STRING) AS country_code,
    CAST(s.region AS STRING) AS region,
    CAST(s.division AS STRING) AS division,
    CAST(s.company_code AS STRING) AS company_code,
    CAST(s.company_name AS STRING) AS company_name,
    CAST(s.company_country_code AS STRING) AS company_country_code,
    CAST(s.storage_location_name AS STRING) AS storage_location_name
  FROM dedup s
  
LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation') e ON e.plant_code <=> s.plant_code AND e.storage_location_code <=> s.storage_location_code AND e.storage_allocation_key > 0
)
SELECT final.*,
  sha2(concat_ws('||', COALESCE(CAST(plant_name AS STRING), '~'), COALESCE(CAST(plant_name_short AS STRING), '~'), COALESCE(CAST(country_code AS STRING), '~'), COALESCE(CAST(region AS STRING), '~'), COALESCE(CAST(division AS STRING), '~'), COALESCE(CAST(company_code AS STRING), '~'), COALESCE(CAST(company_name AS STRING), '~'), COALESCE(CAST(company_country_code AS STRING), '~'), COALESCE(CAST(storage_location_name AS STRING), '~')), 256) AS row_hash,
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
ON tgt.plant_code <=> src.plant_code AND tgt.storage_location_code <=> src.storage_location_code AND tgt.src_client <=> src.src_client
-- MATCHED (key exists in the table) and the row hash is different, or the row was soft-deleted: update the row
WHEN MATCHED AND (tgt.row_hash <> src.row_hash OR tgt.is_deleted) THEN UPDATE SET
    tgt.storage_allocation_key = src.storage_allocation_key,
    tgt.storage_allocation_primary_key = src.storage_allocation_primary_key,
    tgt.plant_code = src.plant_code,
    tgt.storage_location_code = src.storage_location_code,
    tgt.plant_name = src.plant_name,
    tgt.plant_name_short = src.plant_name_short,
    tgt.country_code = src.country_code,
    tgt.region = src.region,
    tgt.division = src.division,
    tgt.company_code = src.company_code,
    tgt.company_name = src.company_name,
    tgt.company_country_code = src.company_country_code,
    tgt.storage_location_name = src.storage_location_name,
    tgt.row_hash = src.row_hash,
    tgt.src_system = src.src_system,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id,
    tgt.src_client = src.src_client,
    tgt.is_deleted = src.is_deleted
-- MATCHED and the hash is the same: no clause, the row is left untouched (this is what makes reruns cheap)
-- NOT MATCHED (new key): insert the row
WHEN NOT MATCHED THEN INSERT (storage_allocation_key, storage_allocation_primary_key, plant_code, storage_location_code, plant_name, plant_name_short, country_code, region, division, company_code, company_name, company_country_code, storage_location_name, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted)
  VALUES (src.storage_allocation_key, src.storage_allocation_primary_key, src.plant_code, src.storage_location_code, src.plant_name, src.plant_name_short, src.country_code, src.region, src.division, src.company_code, src.company_name, src.company_country_code, src.storage_location_name, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted)
-- NOT MATCHED BY SOURCE (in the table, no longer in Silver): soft delete, never a physical delete
WHEN NOT MATCHED BY SOURCE AND NOT tgt.is_deleted AND tgt.storage_allocation_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_storage_allocation' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN storage_allocation_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_storage_allocation')
