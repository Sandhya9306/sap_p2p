# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup: catalog `sap_p2p` and the medallion layout
# MAGIC Run once per environment. Safe to re-run: every step is `IF NOT EXISTS`.
# MAGIC
# MAGIC | Schema | Layer | What lives here |
# MAGIC |---|---|---|
# MAGIC | `landing` | Landing | Volume `sap`: the SAP extract CSV files exactly as delivered (never edited) |
# MAGIC | `bronze` | Bronze | One Delta table per SAP table, raw text columns + `_source_file`, `_ingested_at`, `_run_id` |
# MAGIC | `silver` | Silver | Cleaned and typed business tables (config driven) + `dwh_insert_date`, `dwh_update_date`, `dwh_load_batch_id`, `source_system` |
# MAGIC | `silver_rejects` | Silver | Rows that failed a rule (for example an empty key), one table per Silver table |
# MAGIC | `gold` | Gold | 16 dimensions and 10 facts (star schema) + `row_hash`, `src_system`, `dw_insert_timestamp`, `dw_update_timestamp`, `dw_batch_id` |
# MAGIC | `gold_stage` | Gold | Staging copy of each Gold table for the current run (what the MERGE reads) |
# MAGIC | `config` | Config | Volume `files`: `bronze_objects.csv`, `silver_transform_config.json`, `gold_config.json`, `gold_load_order.json` |
# MAGIC | `audit` | Audit | `pipeline_run_log`, `bronze_file_log`, `watermark`, `audit_check_result` |
# MAGIC
# MAGIC **Free Edition note:** if `CREATE CATALOG` is refused, create the catalog once in Catalog Explorer (+ > Create a catalog > Standard, name `sap_p2p`) and run this notebook again.

# COMMAND ----------
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.text("managed_location", "")      # optional storage path for the catalog; leave empty on Free Edition / default storage
dbutils.widgets.text("project_root", "")          # optional: workspace folder of this project, to copy config/*.csv|json into the config Volume
catalog = dbutils.widgets.get("catalog").strip()
loc = dbutils.widgets.get("managed_location").strip()
root = dbutils.widgets.get("project_root").strip().rstrip("/")
assert catalog.replace("_", "").isalnum(), "catalog name may only contain letters, digits and underscore"

# COMMAND ----------
# 1. Catalog
exists = lambda: catalog in [r[0] for r in spark.sql("SHOW CATALOGS").collect()]
if not exists():
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}" + (f" MANAGED LOCATION '{loc}'" if loc else "")
                  + " COMMENT 'SAP S/4HANA procure-to-pay: landing, bronze, silver and gold (medallion)'")
    except Exception as e:
        if not exists():
            raise RuntimeError(f"Could not create catalog {catalog}: {str(e)[:300]}\n"
                               f"Create it in Catalog Explorer (+ > Create a catalog > Standard > {catalog}) and run this notebook again.")
print("catalog:", catalog)

# COMMAND ----------
# 2. Schemas (one per layer)
SCHEMAS = {
    "landing":        "Landing: SAP extract files as delivered (Volume sap). Never edited.",
    "bronze":         "Bronze: raw SAP tables, all columns as text, plus _source_file, _ingested_at, _run_id.",
    "silver":         "Silver: cleaned, typed business tables with dwh_* audit columns.",
    "silver_rejects": "Silver rejects: rows that failed a rule, one table per Silver table.",
    "gold":           "Gold: star schema for the P2P KPIs (dimensions and facts) with dw_* audit columns.",
    "gold_stage":     "Gold staging: rows built from Silver for the current run, read by the MERGE.",
    "config":         "Config: files that drive the load (Volume files).",
    "audit":          "Audit: run log, file log, watermarks and audit check results.",
}
for s, c in SCHEMAS.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s} COMMENT '{c}'")

# 3. Volumes
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.sap COMMENT 'SAP extract CSV files. Full tables: file in the main folder. Incremental tables: file in a dated sub-folder.'")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.config.files COMMENT 'Config files that drive Bronze, Silver and Gold'")

# COMMAND ----------
# 4. Audit tables
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.pipeline_run_log (
    run_id STRING, layer STRING, table_name STRING, load_type STRING, status STRING,
    rows_read BIGINT, rows_written BIGINT, started_at TIMESTAMP, ended_at TIMESTAMP, error STRING)
    COMMENT 'One row per table per run and layer (bronze, silver, gold)'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.bronze_file_log (
    table_name STRING, file_path STRING, file_mtime BIGINT, run_id STRING, loaded_at TIMESTAMP, rows_in_file BIGINT)
    COMMENT 'Files already merged into Bronze (incremental tables); a re-uploaded file with a new modified time is read again'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.watermark (
    table_name STRING, extract_date DATE, file_region STRING, run_id STRING, loaded_at TIMESTAMP)
    COMMENT 'High-water marks for Silver watermark_delete_insert tables'""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.audit_check_result (
    run_id STRING, checked_at TIMESTAMP, layer STRING, object_name STRING, check_name STRING, status STRING, detail STRING)
    COMMENT 'Result of 95_validate_audit: PASS / FAIL / WARN per object and check'""")
spark.sql(f"""CREATE OR REPLACE VIEW {catalog}.audit.v_latest_run AS
    SELECT layer, run_id, COUNT(*) AS tables, SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS succeeded,
           SUM(CASE WHEN status <> 'ok' THEN 1 ELSE 0 END) AS not_succeeded,
           SUM(rows_written) AS rows_written, MIN(started_at) AS started_at, MAX(ended_at) AS ended_at
    FROM {catalog}.audit.pipeline_run_log
    WHERE run_id IN (SELECT run_id FROM (SELECT run_id, ROW_NUMBER() OVER (PARTITION BY layer ORDER BY MAX(ended_at) DESC) rn
                     FROM {catalog}.audit.pipeline_run_log GROUP BY layer, run_id) WHERE rn = 1)
    GROUP BY layer, run_id""")

# COMMAND ----------
# 5. Config files into the config Volume (optional: only when project_root is given)
FILES = ["bronze_objects.csv", "silver_transform_config.json", "silver_config_full.json", "silver_config_incremental.json",
         "gold_config.json", "gold_load_order.json"]
target = f"/Volumes/{catalog}/config/files"
copied, missing = [], []
if root:
    for f in FILES:
        try:
            dbutils.fs.cp(f"file:{root}/config/{f}", f"{target}/{f}", True)
            copied.append(f)
        except Exception:
            missing.append(f)
    print("copied to", target, ":", copied)
    if missing:
        print("NOT copied (upload them by hand in Catalog Explorer > config > files):", missing)
else:
    print(f"project_root is empty: upload these files to {target} by hand (Catalog Explorer > {catalog} > config > files > Upload):")
    print(" ", ", ".join(FILES))
print(f"Landing folder for the SAP extract files: /Volumes/{catalog}/landing/sap")

# COMMAND ----------
display(spark.sql(f"SHOW SCHEMAS IN {catalog}"))
