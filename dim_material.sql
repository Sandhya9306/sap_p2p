-- Databricks notebook source
-- MAGIC %md
-- MAGIC # dim_material
-- MAGIC **General material data (MARA, MAKT): the same in every plant**
-- MAGIC
-- MAGIC | Design item | Detail |
-- MAGIC |---|---|
-- MAGIC | Name | `dim_material`: General material data (MARA, MAKT): the same in every plant |
-- MAGIC | Object type | Dimension, SCD Type 2 |
-- MAGIC | Grain | One row per material (MARA: material_number) |
-- MAGIC | Surrogate key | `material_key` BIGINT. A new key is given to EVERY version of a material (MAX(key) + ROW_NUMBER()); an unchanged row keeps its key. -1 = Unknown, -2 = Not applicable |
-- MAGIC | Business (merge) key | `material_number` + `src_client` |
-- MAGIC | Readable primary key | material_primary_key + src_client (MANDT) |
-- MAGIC | Hash key | `row_hash` = SHA-256 over 42 attribute columns (each NULL written as '~', joined with '\|\|'). The MERGE compares it with the stored hash: different = changed row |
-- MAGIC | Source tables (Silver) | `material_master` (MARA): General data: type, group, unit, weights<br>`material_description` (MAKT): Descriptions E, D, F, S |
-- MAGIC | Used by facts | `fact_po_order_line`, `fact_supplier_invoice`, `fact_inspection_lot`, `fact_material_stock`, `fact_material_movement`, `fact_demand_forecast`, `fact_projected_stock` |
-- MAGIC | SCD type | Type 2 (full history): when the row hash changes, the current row is closed (is_current = false, effective_to_timestamp = load time) and a NEW row with a NEW surrogate key is inserted (is_current = true). |
-- MAGIC | CDC (change data capture) | Hash-diff CDC. Silver is the change feed (it stamps `dwh_update_date` and `is_deleted` on every change). A dimension is small, so every run re-reads all current Silver rows and compares `row_hash` with the stored one: different = changed (SCD Type 2 action), same = no action, key not in the table = insert, key no longer in Silver = soft delete (`is_deleted = true`). |
-- MAGIC | Data modelling concepts | SCD Type 2 (full history: close old row, insert new row, new surrogate key); surrogate key (BIGINT, never reused) plus business (natural) key; hash key `row_hash` for change detection; unknown members -1 / -2 so a fact never loses a row; audit columns; soft delete. Conformed dimension (shared by 7 facts). |
-- MAGIC | KPIs served | 1 PR-to-PO cycle time (slicer)<br>2 Spend under contract (slicer)<br>3 Maverick spend (slicer)<br>4 Purchase price variance (slicer)<br>5 On-time delivery (slicer)<br>6 On-time in-full (slicer)<br>7 Supplier lead time (slicer)<br>8 Average days late (slicer)<br>9 Supplier PPM (slicer)<br>10 Supplier defect rate (slicer)<br>17 Inventory turnover (slicer)<br>18 Days inventory outstanding (slicer)<br>19 Stockout rate (slicer)<br>20 Slow-moving and obsolete stock (slicer)<br>26 End-to-end P2P cycle time (slicer)<br>27 Cash conversion cycle (slicer)<br>28 Spend under management (slicer)<br>30 Forecast accuracy (WAPE-based) (slicer)<br>31 Projected stock (slicer)<br>32 Forecast bias (slicer)<br>33 Total spend (slicer)<br>35 Open GR/IR balance (slicer)<br>37 PO aging (slicer)<br>38 Overdue deliveries (slicer)<br>39 PR aging (slicer)<br>40 PRs converted to PO (slicer)<br>41 PR approval cycle time (slicer) |
-- MAGIC | Columns still NULL (rule to confirm) | material_desc_upper_en, material_type_desc, material_group_desc, industry_sector_desc, division_desc, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom_desc |
-- MAGIC | History columns | `effective_from_timestamp`, `effective_to_timestamp` (9999-12-31 while current), `is_current`. The first version of a key starts at 1900-01-01 so old documents still find it. Later versions start at the load time of the change |
-- MAGIC | How facts find the version | Point-in-time: the fact picks the version whose effective range contains the fact's own date (posting, invoice or creation date). Snapshot facts use the load date |
-- MAGIC | Modelling note | Conformed dimension: general material data, shared by all material facts. |
-- MAGIC
-- MAGIC **What running this notebook does**
-- MAGIC
-- MAGIC 1. creates the gold schema and the target table if they do not exist
-- MAGIC 2. inserts the unknown members -1 (Unknown) and -2 (Not applicable) once
-- MAGIC 3. builds the rows from Silver (with the row hash) inside the MERGE source query
-- MAGIC 4. stops if the Silver source table is empty (so an empty extract can never flag the whole table as deleted)
-- MAGIC 5. runs the MERGE (rules below)
-- MAGIC 6. shows the checks (one current version per key)
-- MAGIC
-- MAGIC **MERGE rules**
-- MAGIC
-- MAGIC | Case | Condition | Action |
-- MAGIC |---|---|---|
-- MAGIC | MATCHED, changed | key found in the table (current row) and `row_hash` differs | Close the current version: `is_current = false`, `effective_to_timestamp` = load time |
-- MAGIC | MATCHED, back again | key found, hash same, row was soft-deleted | Reinstate: `is_deleted = false` |
-- MAGIC | MATCHED, unchanged | key found, hash same | No action |
-- MAGIC | NOT MATCHED | key not in the table, or the new version of a changed key | Insert a row with a new surrogate key, `is_current = true`, `effective_to_timestamp` = 9999-12-31 |
-- MAGIC | NOT MATCHED BY SOURCE | current row not in Silver any more | Soft delete: `is_deleted = true` (history rows and -1/-2 are skipped) |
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
-- MAGIC | `material_key` | BIGINT | SK | generated | Surrogate key: ROW_NUMBER() + highest existing key. Stable: never reassigned |
-- MAGIC | `material_primary_key` | STRING | BK | calculated / MATNR : WERKS | material_number (one row per material) |
-- MAGIC | `material_number` | STRING | BK | material_master (MARA) / MARA.MATNR | Material number |
-- MAGIC | `material_desc_en` | STRING |  | material_description (MAKT) / MAKT.MAKTX, SPRAS = E | English description |
-- MAGIC | `material_desc_de` | STRING |  | material_description (MAKT) / MAKT.MAKTX, SPRAS = D | German description |
-- MAGIC | `material_desc_fr` | STRING |  | material_description (MAKT) / MAKT.MAKTX, SPRAS = F | French description |
-- MAGIC | `material_desc_es` | STRING |  | material_description (MAKT) / MAKT.MAKTX, SPRAS = S | Spanish description |
-- MAGIC | `material_desc_upper_en` | STRING |  | calculated / UPPER(MAKT.MAKTX) | English description in capitals, for search |
-- MAGIC | `ean_upc_number` | STRING |  | material_master (MARA) / MARA.EAN11 | EAN or UPC barcode number |
-- MAGIC | `material_type` | STRING |  | material_master (MARA) / MARA.MTART | Material type code |
-- MAGIC | `material_type_desc` | STRING |  | calculated / MARA.MTART | Description of material type (code carried until a text table is joined) |
-- MAGIC | `material_group` | STRING |  | material_master (MARA) / MARA.MATKL | Material group code |
-- MAGIC | `material_group_desc` | STRING |  | calculated / MARA.MATKL | Description of material group (code carried until a text table is joined) |
-- MAGIC | `industry_sector` | STRING |  | material_master (MARA) / MARA.MBRSH | Industry sector |
-- MAGIC | `industry_sector_desc` | STRING |  | calculated / MARA.MBRSH | Description of industry sector |
-- MAGIC | `division` | STRING |  | material_master (MARA) / MARA.SPART | Division |
-- MAGIC | `division_desc` | STRING |  | calculated / MARA.SPART | Description of division |
-- MAGIC | `product_hierarchy` | STRING |  | material_master (MARA) / MARA.PRDHA | Full product hierarchy code |
-- MAGIC | `prod_hier_lvl1` | STRING |  | calculated / MARA.PRDHA | First 5 characters of the product hierarchy |
-- MAGIC | `prod_hier_lvl2` | STRING |  | calculated / MARA.PRDHA | First 10 characters |
-- MAGIC | `prod_hier_lvl3` | STRING |  | calculated / MARA.PRDHA | Full 18 characters |
-- MAGIC | `base_uom` | STRING |  | material_master (MARA) / MARA.MEINS | Base unit of measure |
-- MAGIC | `base_uom_desc` | STRING |  | calculated / MARA.MEINS | Description of base unit |
-- MAGIC | `order_uom` | STRING |  | material_master (MARA) / MARA.BSTME | Order unit; blank when same as base unit |
-- MAGIC | `gross_weight` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.BRGEW | Gross weight of one unit |
-- MAGIC | `net_weight` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.NTGEW | Net weight of one unit |
-- MAGIC | `weight_unit` | STRING |  | material_master (MARA) / MARA.GEWEI | Unit of the weights |
-- MAGIC | `volume` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.VOLUM | Volume |
-- MAGIC | `volume_unit` | STRING |  | material_master (MARA) / MARA.VOLEH | Volume unit |
-- MAGIC | `length` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.LAENG | Length |
-- MAGIC | `width` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.BREIT | Width |
-- MAGIC | `height` | DECIMAL(13, 3) |  | material_master (MARA) / MARA.HOEHE | Height |
-- MAGIC | `dimension_unit` | STRING |  | material_master (MARA) / MARA.MEABM | Unit of length, width, height |
-- MAGIC | `transportation_group` | STRING |  | material_master (MARA) / MARA.TRAGR | Transportation group |
-- MAGIC | `cross_plant_status` | STRING |  | material_master (MARA) / MARA.MSTAE | Cross-plant material status |
-- MAGIC | `cross_plant_status_valid_from` | DATE |  | material_master (MARA) / MARA.MSTDE | Date the cross-plant status is valid from |
-- MAGIC | `batch_mgmt_indicator` | STRING |  | material_master (MARA) / MARA.XCHPF | Batch management indicator (X = on) |
-- MAGIC | `deletion_flag_central` | STRING |  | material_master (MARA) / MARA.LVORM | Deletion flag at client level |
-- MAGIC | `hazardous_material_number` | STRING |  | material_master (MARA) / MARA.STOFF | Hazardous material number |
-- MAGIC | `qm_procurement_active` | STRING |  | material_master (MARA) / MARA.QMPUR | QM in procurement active (X = on) |
-- MAGIC | `total_shelf_life_days` | INT |  | material_master (MARA) / MARA.MHDHB | Total shelf life in days |
-- MAGIC | `min_remaining_shelf_life_days` | INT |  | material_master (MARA) / MARA.MHDRZ | Minimum remaining shelf life in days |
-- MAGIC | `material_created_date` | DATE |  | material_master (MARA) / MARA.ERSDA | Date the material was created |
-- MAGIC | `material_created_by` | STRING |  | material_master (MARA) / MARA.ERNAM | User who created the material |
-- MAGIC | `material_last_changed_by` | STRING |  | material_master (MARA) / MARA.AENAM | User who last changed it; falls back to created by |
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

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') (
  material_key BIGINT,
  material_primary_key STRING,
  material_number STRING,
  material_desc_en STRING,
  material_desc_de STRING,
  material_desc_fr STRING,
  material_desc_es STRING,
  material_desc_upper_en STRING,
  ean_upc_number STRING,
  material_type STRING,
  material_type_desc STRING,
  material_group STRING,
  material_group_desc STRING,
  industry_sector STRING,
  industry_sector_desc STRING,
  division STRING,
  division_desc STRING,
  product_hierarchy STRING,
  prod_hier_lvl1 STRING,
  prod_hier_lvl2 STRING,
  prod_hier_lvl3 STRING,
  base_uom STRING,
  base_uom_desc STRING,
  order_uom STRING,
  gross_weight DECIMAL(13, 3),
  net_weight DECIMAL(13, 3),
  weight_unit STRING,
  volume DECIMAL(13, 3),
  volume_unit STRING,
  length DECIMAL(13, 3),
  width DECIMAL(13, 3),
  height DECIMAL(13, 3),
  dimension_unit STRING,
  transportation_group STRING,
  cross_plant_status STRING,
  cross_plant_status_valid_from DATE,
  batch_mgmt_indicator STRING,
  deletion_flag_central STRING,
  hazardous_material_number STRING,
  qm_procurement_active STRING,
  total_shelf_life_days INT,
  min_remaining_shelf_life_days INT,
  material_created_date DATE,
  material_created_by STRING,
  material_last_changed_by STRING,
  row_hash STRING,
  src_system STRING,
  dw_insert_timestamp TIMESTAMP,
  dw_update_timestamp TIMESTAMP,
  dw_batch_id STRING,
  src_client STRING,
  is_deleted BOOLEAN,
  effective_from_timestamp TIMESTAMP,
  effective_to_timestamp TIMESTAMP,
  is_current BOOLEAN
) USING DELTA

-- COMMAND ----------

INSERT INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') (material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current)
SELECT * FROM (SELECT CAST(-1 AS BIGINT) AS material_key, '-1' AS material_primary_key, '-1' AS material_number, 'Unknown' AS material_desc_en, 'Unknown' AS material_desc_de, 'Unknown' AS material_desc_fr, 'Unknown' AS material_desc_es, 'Unknown' AS material_desc_upper_en, 'Unknown' AS ean_upc_number, 'Unknown' AS material_type, 'Unknown' AS material_type_desc, 'Unknown' AS material_group, 'Unknown' AS material_group_desc, 'Unknown' AS industry_sector, 'Unknown' AS industry_sector_desc, 'Unknown' AS division, 'Unknown' AS division_desc, 'Unknown' AS product_hierarchy, 'Unknown' AS prod_hier_lvl1, 'Unknown' AS prod_hier_lvl2, 'Unknown' AS prod_hier_lvl3, 'Unknown' AS base_uom, 'Unknown' AS base_uom_desc, 'Unknown' AS order_uom, CAST(NULL AS DECIMAL(13, 3)) AS gross_weight, CAST(NULL AS DECIMAL(13, 3)) AS net_weight, 'Unknown' AS weight_unit, CAST(NULL AS DECIMAL(13, 3)) AS volume, 'Unknown' AS volume_unit, CAST(NULL AS DECIMAL(13, 3)) AS length, CAST(NULL AS DECIMAL(13, 3)) AS width, CAST(NULL AS DECIMAL(13, 3)) AS height, 'Unknown' AS dimension_unit, 'Unknown' AS transportation_group, 'Unknown' AS cross_plant_status, CAST(NULL AS DATE) AS cross_plant_status_valid_from, 'Unknown' AS batch_mgmt_indicator, 'Unknown' AS deletion_flag_central, 'Unknown' AS hazardous_material_number, 'Unknown' AS qm_procurement_active, CAST(NULL AS INT) AS total_shelf_life_days, CAST(NULL AS INT) AS min_remaining_shelf_life_days, CAST(NULL AS DATE) AS material_created_date, 'Unknown' AS material_created_by, 'Unknown' AS material_last_changed_by, 'Unknown' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current UNION ALL SELECT CAST(-2 AS BIGINT) AS material_key, '-2' AS material_primary_key, '-2' AS material_number, 'Not applicable' AS material_desc_en, 'Not applicable' AS material_desc_de, 'Not applicable' AS material_desc_fr, 'Not applicable' AS material_desc_es, 'Not applicable' AS material_desc_upper_en, 'Not applicable' AS ean_upc_number, 'Not applicable' AS material_type, 'Not applicable' AS material_type_desc, 'Not applicable' AS material_group, 'Not applicable' AS material_group_desc, 'Not applicable' AS industry_sector, 'Not applicable' AS industry_sector_desc, 'Not applicable' AS division, 'Not applicable' AS division_desc, 'Not applicable' AS product_hierarchy, 'Not applicable' AS prod_hier_lvl1, 'Not applicable' AS prod_hier_lvl2, 'Not applicable' AS prod_hier_lvl3, 'Not applicable' AS base_uom, 'Not applicable' AS base_uom_desc, 'Not applicable' AS order_uom, CAST(NULL AS DECIMAL(13, 3)) AS gross_weight, CAST(NULL AS DECIMAL(13, 3)) AS net_weight, 'Not applicable' AS weight_unit, CAST(NULL AS DECIMAL(13, 3)) AS volume, 'Not applicable' AS volume_unit, CAST(NULL AS DECIMAL(13, 3)) AS length, CAST(NULL AS DECIMAL(13, 3)) AS width, CAST(NULL AS DECIMAL(13, 3)) AS height, 'Not applicable' AS dimension_unit, 'Not applicable' AS transportation_group, 'Not applicable' AS cross_plant_status, CAST(NULL AS DATE) AS cross_plant_status_valid_from, 'Not applicable' AS batch_mgmt_indicator, 'Not applicable' AS deletion_flag_central, 'Not applicable' AS hazardous_material_number, 'Not applicable' AS qm_procurement_active, CAST(NULL AS INT) AS total_shelf_life_days, CAST(NULL AS INT) AS min_remaining_shelf_life_days, CAST(NULL AS DATE) AS material_created_date, 'Not applicable' AS material_created_by, 'Not applicable' AS material_last_changed_by, 'Not applicable' AS row_hash, 'SAP' AS src_system, current_timestamp() AS dw_insert_timestamp, current_timestamp() AS dw_update_timestamp, CAST(:run_id AS STRING) AS dw_batch_id, CAST(:client AS STRING) AS src_client, false AS is_deleted, TIMESTAMP'1900-01-01 00:00:00' AS effective_from_timestamp, TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp, true AS is_current) u
WHERE NOT EXISTS (SELECT 1 FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') t WHERE t.material_key = u.material_key)

-- COMMAND ----------

-- Safety stop: never merge when Silver is empty (it would flag the whole table as deleted)
SELECT assert_true((SELECT COUNT(*) FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_master')) > 0, 'Silver source material_master for dim_material is empty - load stopped') AS source_not_empty

-- COMMAND ----------

-- SCD Type 2 MERGE. The source is the source query twice:
--   pass 1 (_close_pass = true)  every source row: used to CLOSE the current version when its hash changed, and to INSERT a brand-new key
--   pass 2 (_close_pass = false) only source rows whose hash differs from the current version: used to INSERT the new version (they can never match, so they always insert)
MERGE INTO IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') AS tgt
USING (
  WITH staged AS (
/* source:begin */
SELECT material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current
FROM (
WITH stg AS (
-- dim_material: One row per material (MARA: material_number)
-- Columns marked TODO are emitted as NULL until the business rule is confirmed (listed in the header cell).
-- TODO columns (emitted as NULL until the rule is confirmed): material_desc_upper_en, material_type_desc, material_group_desc, industry_sector_desc, division_desc, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom_desc
WITH base AS (
  SELECT
    b.material_number AS material_number,
    s1.material_description AS material_desc_en,
    s1.material_description AS material_desc_de,
    s1.material_description AS material_desc_fr,
    s1.material_description AS material_desc_es,
    b.ean_upc_number AS ean_upc_number,
    b.material_type AS material_type,
    b.material_group AS material_group,
    b.industry_sector AS industry_sector,
    b.division AS division,
    b.product_hierarchy AS product_hierarchy,
    b.base_uom AS base_uom,
    b.order_uom AS order_uom,
    b.gross_weight AS gross_weight,
    b.net_weight AS net_weight,
    b.weight_unit AS weight_unit,
    b.volume AS volume,
    b.volume_unit AS volume_unit,
    b.length AS length,
    b.width AS width,
    b.height AS height,
    b.dimension_unit AS dimension_unit,
    b.transportation_group AS transportation_group,
    b.cross_plant_status AS cross_plant_status,
    b.cross_plant_status_valid_from AS cross_plant_status_valid_from,
    b.batch_mgmt_indicator AS batch_mgmt_indicator,
    b.deletion_flag_central AS deletion_flag_central,
    b.hazardous_material_number AS hazardous_material_number,
    b.qm_procurement_active AS qm_procurement_active,
    b.total_shelf_life_days AS total_shelf_life_days,
    b.min_remaining_shelf_life_days AS min_remaining_shelf_life_days,
    b.material_created_date AS material_created_date,
    b.material_created_by AS material_created_by,
    b.material_last_changed_by AS material_last_changed_by
  FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_master') b
  LEFT JOIN (SELECT x.* FROM (SELECT t.*, ROW_NUMBER() OVER (PARTITION BY client, material_number ORDER BY dwh_update_date DESC) AS _rn FROM IDENTIFIER(:catalog || '.' || :silver_schema || '.material_description') t) x WHERE x._rn = 1) s1 ON b.client = s1.client AND b.material_number = s1.material_number
  WHERE COALESCE(b.is_deleted,false) = false 
)
SELECT base.*,
  CONCAT_WS(':', material_number) AS material_primary_key,
  NULL AS material_desc_upper_en,
  NULL AS material_type_desc,
  NULL AS material_group_desc,
  NULL AS industry_sector_desc,
  NULL AS division_desc,
  NULL AS prod_hier_lvl1,
  NULL AS prod_hier_lvl2,
  NULL AS prod_hier_lvl3,
  NULL AS base_uom_desc
FROM base
),
dedup AS (
  SELECT * FROM (SELECT stg.*, ROW_NUMBER() OVER (PARTITION BY stg.material_number ORDER BY stg.material_number) AS _rn FROM stg) WHERE _rn = 1
),
final AS (
  SELECT
    CAST(s.material_primary_key AS STRING) AS material_primary_key,
    CAST(s.material_number AS STRING) AS material_number,
    CAST(s.material_desc_en AS STRING) AS material_desc_en,
    CAST(s.material_desc_de AS STRING) AS material_desc_de,
    CAST(s.material_desc_fr AS STRING) AS material_desc_fr,
    CAST(s.material_desc_es AS STRING) AS material_desc_es,
    CAST(s.material_desc_upper_en AS STRING) AS material_desc_upper_en,
    CAST(s.ean_upc_number AS STRING) AS ean_upc_number,
    CAST(s.material_type AS STRING) AS material_type,
    CAST(s.material_type_desc AS STRING) AS material_type_desc,
    CAST(s.material_group AS STRING) AS material_group,
    CAST(s.material_group_desc AS STRING) AS material_group_desc,
    CAST(s.industry_sector AS STRING) AS industry_sector,
    CAST(s.industry_sector_desc AS STRING) AS industry_sector_desc,
    CAST(s.division AS STRING) AS division,
    CAST(s.division_desc AS STRING) AS division_desc,
    CAST(s.product_hierarchy AS STRING) AS product_hierarchy,
    CAST(s.prod_hier_lvl1 AS STRING) AS prod_hier_lvl1,
    CAST(s.prod_hier_lvl2 AS STRING) AS prod_hier_lvl2,
    CAST(s.prod_hier_lvl3 AS STRING) AS prod_hier_lvl3,
    CAST(s.base_uom AS STRING) AS base_uom,
    CAST(s.base_uom_desc AS STRING) AS base_uom_desc,
    CAST(s.order_uom AS STRING) AS order_uom,
    CAST(s.gross_weight AS DECIMAL(13, 3)) AS gross_weight,
    CAST(s.net_weight AS DECIMAL(13, 3)) AS net_weight,
    CAST(s.weight_unit AS STRING) AS weight_unit,
    CAST(s.volume AS DECIMAL(13, 3)) AS volume,
    CAST(s.volume_unit AS STRING) AS volume_unit,
    CAST(s.length AS DECIMAL(13, 3)) AS length,
    CAST(s.width AS DECIMAL(13, 3)) AS width,
    CAST(s.height AS DECIMAL(13, 3)) AS height,
    CAST(s.dimension_unit AS STRING) AS dimension_unit,
    CAST(s.transportation_group AS STRING) AS transportation_group,
    CAST(s.cross_plant_status AS STRING) AS cross_plant_status,
    CAST(s.cross_plant_status_valid_from AS DATE) AS cross_plant_status_valid_from,
    CAST(s.batch_mgmt_indicator AS STRING) AS batch_mgmt_indicator,
    CAST(s.deletion_flag_central AS STRING) AS deletion_flag_central,
    CAST(s.hazardous_material_number AS STRING) AS hazardous_material_number,
    CAST(s.qm_procurement_active AS STRING) AS qm_procurement_active,
    CAST(s.total_shelf_life_days AS INT) AS total_shelf_life_days,
    CAST(s.min_remaining_shelf_life_days AS INT) AS min_remaining_shelf_life_days,
    CAST(s.material_created_date AS DATE) AS material_created_date,
    CAST(s.material_created_by AS STRING) AS material_created_by,
    CAST(s.material_last_changed_by AS STRING) AS material_last_changed_by
  FROM dedup s
)
,
hashed AS (
  SELECT final.*,
    sha2(concat_ws('||', COALESCE(CAST(material_desc_en AS STRING), '~'), COALESCE(CAST(material_desc_de AS STRING), '~'), COALESCE(CAST(material_desc_fr AS STRING), '~'), COALESCE(CAST(material_desc_es AS STRING), '~'), COALESCE(CAST(material_desc_upper_en AS STRING), '~'), COALESCE(CAST(ean_upc_number AS STRING), '~'), COALESCE(CAST(material_type AS STRING), '~'), COALESCE(CAST(material_type_desc AS STRING), '~'), COALESCE(CAST(material_group AS STRING), '~'), COALESCE(CAST(material_group_desc AS STRING), '~'), COALESCE(CAST(industry_sector AS STRING), '~'), COALESCE(CAST(industry_sector_desc AS STRING), '~'), COALESCE(CAST(division AS STRING), '~'), COALESCE(CAST(division_desc AS STRING), '~'), COALESCE(CAST(product_hierarchy AS STRING), '~'), COALESCE(CAST(prod_hier_lvl1 AS STRING), '~'), COALESCE(CAST(prod_hier_lvl2 AS STRING), '~'), COALESCE(CAST(prod_hier_lvl3 AS STRING), '~'), COALESCE(CAST(base_uom AS STRING), '~'), COALESCE(CAST(base_uom_desc AS STRING), '~'), COALESCE(CAST(order_uom AS STRING), '~'), COALESCE(CAST(gross_weight AS STRING), '~'), COALESCE(CAST(net_weight AS STRING), '~'), COALESCE(CAST(weight_unit AS STRING), '~'), COALESCE(CAST(volume AS STRING), '~'), COALESCE(CAST(volume_unit AS STRING), '~'), COALESCE(CAST(length AS STRING), '~'), COALESCE(CAST(width AS STRING), '~'), COALESCE(CAST(height AS STRING), '~'), COALESCE(CAST(dimension_unit AS STRING), '~'), COALESCE(CAST(transportation_group AS STRING), '~'), COALESCE(CAST(cross_plant_status AS STRING), '~'), COALESCE(CAST(cross_plant_status_valid_from AS STRING), '~'), COALESCE(CAST(batch_mgmt_indicator AS STRING), '~'), COALESCE(CAST(deletion_flag_central AS STRING), '~'), COALESCE(CAST(hazardous_material_number AS STRING), '~'), COALESCE(CAST(qm_procurement_active AS STRING), '~'), COALESCE(CAST(total_shelf_life_days AS STRING), '~'), COALESCE(CAST(min_remaining_shelf_life_days AS STRING), '~'), COALESCE(CAST(material_created_date AS STRING), '~'), COALESCE(CAST(material_created_by AS STRING), '~'), COALESCE(CAST(material_last_changed_by AS STRING), '~')), 256) AS row_hash
  FROM final
),
keyed AS (
  -- SCD Type 2 key rule: an unchanged row keeps its current surrogate key; a new or changed row gets MAX(key) + ROW_NUMBER() (a new key for every version)
  SELECT h.*,
    CAST(CASE WHEN e.material_key IS NOT NULL AND e.row_hash = h.row_hash THEN e.material_key
              ELSE (SELECT COALESCE(MAX(material_key), 0) FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material')) + ROW_NUMBER() OVER (PARTITION BY (e.material_key IS NOT NULL AND e.row_hash = h.row_hash) ORDER BY h.material_number) END AS BIGINT) AS material_key,
    CASE WHEN e.material_key IS NULL THEN TIMESTAMP'1900-01-01 00:00:00' ELSE current_timestamp() END AS effective_from_timestamp
  FROM hashed h
  LEFT JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') e ON e.material_number <=> h.material_number AND e.is_current AND e.material_key > 0
)
SELECT keyed.*,
  'SAP' AS src_system,
  current_timestamp() AS dw_insert_timestamp,
  current_timestamp() AS dw_update_timestamp,
  CAST(:run_id AS STRING) AS dw_batch_id,
  CAST(:client AS STRING) AS src_client,
  false AS is_deleted,
  TIMESTAMP'9999-12-31 00:00:00' AS effective_to_timestamp,
  true AS is_current
FROM keyed
) x
/* source:end */
  )
  SELECT s.*, true AS _close_pass FROM staged s
  UNION ALL
  SELECT s.*, false AS _close_pass FROM staged s
  JOIN IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') c ON c.material_number <=> s.material_number AND c.src_client <=> s.src_client AND c.is_current AND c.material_key > 0 AND c.row_hash <> s.row_hash
) AS src
ON tgt.material_number <=> src.material_number AND tgt.src_client <=> src.src_client AND tgt.is_current AND src._close_pass
-- MATCHED, hash different: the attributes changed -> close the current version (history kept)
WHEN MATCHED AND tgt.row_hash <> src.row_hash THEN UPDATE SET
    tgt.is_current = false,
    tgt.effective_to_timestamp = src.dw_update_timestamp,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id
-- MATCHED, hash same, row was soft-deleted: the key is back in the source -> reinstate it
WHEN MATCHED AND tgt.is_deleted AND tgt.row_hash = src.row_hash THEN UPDATE SET
    tgt.is_deleted = false,
    tgt.dw_update_timestamp = src.dw_update_timestamp,
    tgt.dw_batch_id = src.dw_batch_id
-- MATCHED, hash same, not deleted: nothing changed -> no clause, the row is left untouched
-- NOT MATCHED (by target): a new key (first version) or the new version of a changed key -> insert
WHEN NOT MATCHED THEN INSERT (material_key, material_primary_key, material_number, material_desc_en, material_desc_de, material_desc_fr, material_desc_es, material_desc_upper_en, ean_upc_number, material_type, material_type_desc, material_group, material_group_desc, industry_sector, industry_sector_desc, division, division_desc, product_hierarchy, prod_hier_lvl1, prod_hier_lvl2, prod_hier_lvl3, base_uom, base_uom_desc, order_uom, gross_weight, net_weight, weight_unit, volume, volume_unit, length, width, height, dimension_unit, transportation_group, cross_plant_status, cross_plant_status_valid_from, batch_mgmt_indicator, deletion_flag_central, hazardous_material_number, qm_procurement_active, total_shelf_life_days, min_remaining_shelf_life_days, material_created_date, material_created_by, material_last_changed_by, row_hash, src_system, dw_insert_timestamp, dw_update_timestamp, dw_batch_id, src_client, is_deleted, effective_from_timestamp, effective_to_timestamp, is_current)
  VALUES (src.material_key, src.material_primary_key, src.material_number, src.material_desc_en, src.material_desc_de, src.material_desc_fr, src.material_desc_es, src.material_desc_upper_en, src.ean_upc_number, src.material_type, src.material_type_desc, src.material_group, src.material_group_desc, src.industry_sector, src.industry_sector_desc, src.division, src.division_desc, src.product_hierarchy, src.prod_hier_lvl1, src.prod_hier_lvl2, src.prod_hier_lvl3, src.base_uom, src.base_uom_desc, src.order_uom, src.gross_weight, src.net_weight, src.weight_unit, src.volume, src.volume_unit, src.length, src.width, src.height, src.dimension_unit, src.transportation_group, src.cross_plant_status, src.cross_plant_status_valid_from, src.batch_mgmt_indicator, src.deletion_flag_central, src.hazardous_material_number, src.qm_procurement_active, src.total_shelf_life_days, src.min_remaining_shelf_life_days, src.material_created_date, src.material_created_by, src.material_last_changed_by, src.row_hash, src.src_system, src.dw_insert_timestamp, src.dw_update_timestamp, src.dw_batch_id, src.src_client, src.is_deleted, src.effective_from_timestamp, src.effective_to_timestamp, src.is_current)
-- NOT MATCHED BY SOURCE: the current row is no longer in Silver -> soft delete (history rows are never touched, unknown members -1/-2 are skipped)
WHEN NOT MATCHED BY SOURCE AND tgt.is_current AND NOT tgt.is_deleted AND tgt.material_key > 0 THEN UPDATE SET tgt.is_deleted = true, tgt.dw_update_timestamp = current_timestamp()

-- COMMAND ----------

SELECT 'dim_material' AS table_name, COUNT(*) AS total_rows,
       SUM(CASE WHEN material_key < 0 THEN 1 ELSE 0 END) AS unknown_members,
       SUM(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS soft_deleted,
       SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_versions,
       SUM(CASE WHEN NOT is_current THEN 1 ELSE 0 END) AS history_versions
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material')

-- COMMAND ----------

-- SCD Type 2 guard: every business key must have exactly ONE current version
SELECT assert_true((SELECT COUNT(*) FROM (SELECT material_number FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.dim_material') WHERE is_current AND material_key > 0 GROUP BY material_number HAVING COUNT(*) > 1)) = 0, 'dim_material: more than one current version for a key') AS one_current_version_per_key
