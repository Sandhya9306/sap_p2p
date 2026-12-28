# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver transform (generic, driven by silver_transform_config.json)
# MAGIC One notebook for every Silver table. The JSON says what to read, how to clean each column and how to load it.
# MAGIC Called from the orchestrator with `dbutils.notebook.run`, once per table (or once for ALL).
# MAGIC
# MAGIC | load_type in JSON | what happens |
# MAGIC |---|---|
# MAGIC | `full` | Silver is replaced by the transformed Bronze (mirrors source deletes) |
# MAGIC | `incremental` | rows newer than the Silver high-water mark are MERGEd on `pk_columns` |
# MAGIC | `watermark_delete_insert` | only new / re-delivered (extract_date, region) slices are deleted and reloaded |
# MAGIC
# MAGIC `load_mode = full` in the widget forces a full rebuild of every selected table (first load / reset).

# COMMAND ----------
# Helper functions (PySpark). They read the JSON rules and build / load each Silver table.
def load_config(path):
    if path.startswith("/Volumes") or path.startswith("/dbfs") or path.startswith("/Workspace") or path.startswith("/"):
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    raise ValueError("config_path must be an absolute path (Volume, Workspace or DBFS FUSE path)")


def is_enabled(cfg, tbl):
    """global_enabled: true = force all on, false = force all off, null = use each table's own flag."""
    g = cfg.get("global_enabled")
    return bool(g) if g is not None else bool(tbl.get("enabled", False))


def bronze_name(catalog, bronze_schema, obj):
    return f"{catalog}.{bronze_schema}.{obj}"


def silver_name(catalog, silver_schema, obj):
    return f"{catalog}.{silver_schema}.{obj}"


def _fill(expr, run_id):
    return expr.replace("{run_id}", run_id)


def build_silver_df(spark, tbl, catalog, bronze_schema, run_id):
    """Return the transformed Silver DataFrame (business columns + audit fields) for one table block."""
    if tbl.get("sql"):
        sql = tbl["sql"].replace("{bronze}", f"{catalog}.{bronze_schema}")
        df = spark.sql(sql)
    else:
        src = spark.table(bronze_name(catalog, bronze_schema, tbl["bronze_object"]))
        present = {c.upper(): c for c in src.columns}
        cols = []
        for raw, spec in tbl["columns"].items():
            actual = present.get(raw.upper())
            if actual is None:
                cols.append(F.lit(None).cast("string").alias(spec["alias"]))
                continue
            cols.append(F.expr(spec["transform"].replace("{col}", f"`{actual}`")).alias(spec["alias"]))
        df = src.select(*cols)
    for name, expr in tbl.get("audit_fields", {}).items():
        df = df.withColumn(name, F.expr(_fill(expr, run_id)))
    return df


def split_pk_nulls(df, pk_columns):
    """Rows with a NULL or blank primary key go to quarantine (assertions.on_pk_null = quarantine)."""
    bad = None
    for c in pk_columns:
        cond = F.col(c).isNull() | (F.col(c).cast("string") == "")
        bad = cond if bad is None else (bad | cond)
    return df.filter(~bad), df.filter(bad)


def dedupe_latest(df, pk_columns, order_col):
    w = Window.partitionBy(*pk_columns).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def table_exists(spark, name):
    return spark.catalog.tableExists(name)


def write_full(spark, df, target):
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))


def merge_incremental(spark, df, target, pk_columns):
    from delta.tables import DeltaTable
    df = dedupe_latest(df, pk_columns, "dwh_update_date")
    cond = " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in pk_columns)
    update_cols = {c: f"s.`{c}`" for c in df.columns if c != "dwh_insert_date"}
    (DeltaTable.forName(spark, target).alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdate(set=update_cols)
        .whenNotMatchedInsertAll().execute())


def high_watermark(spark, target, date_column):
    return spark.table(target).agg(F.max(date_column)).collect()[0][0]


def apply_retention(spark, target, retention):
    if not retention or not retention.get("enabled"):
        return
    years = int(retention.get("retention_years", 5))
    col = retention["date_column"]
    spark.sql(f"DELETE FROM {target} WHERE `{col}` < add_months(current_date(), -{12 * years})")


def watermark_delete_insert(spark, df, target, wm, audit_table, table_key, run_id):
    """Replace only the (extract_date, file_region) slices that are new or re-delivered."""
    keys = wm["keys"]
    new_slices = df.select(*keys).distinct()
    if table_exists(spark, target):
        new_slices.createOrReplaceTempView("_new_slices")
        cond = " AND ".join(f"t.`{k}` <=> n.`{k}`" for k in keys)
        spark.sql(f"MERGE INTO {target} t USING _new_slices n ON {cond} WHEN MATCHED THEN DELETE")
        df.write.format("delta").mode("append").saveAsTable(target)
    else:
        write_full(spark, df, target)
    rows = (new_slices.withColumn("table_name", F.lit(table_key)).withColumn("run_id", F.lit(run_id))
            .withColumn("loaded_at", F.current_timestamp()))
    rows.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(audit_table)

def log_run(spark, catalog, layer, table, load_type, status, rows_read=None, rows_written=None,
            run_id=None, started=None, error=None):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.audit")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.pipeline_run_log (
        run_id STRING, layer STRING, table_name STRING, load_type STRING, status STRING,
        rows_read BIGINT, rows_written BIGINT, started_at TIMESTAMP, ended_at TIMESTAMP, error STRING)""")
    row = (run_id, layer, table, load_type, status, rows_read, rows_written,
           started or datetime.utcnow(), datetime.utcnow(), (error or "")[:4000] or None)
    schema = ("run_id string, layer string, table_name string, load_type string, status string, "
              "rows_read long, rows_written long, started_at timestamp, ended_at timestamp, error string")
    spark.createDataFrame([row], schema).write.format("delta").mode("append").saveAsTable(f"{catalog}.audit.pipeline_run_log")

# COMMAND ----------
dbutils.widgets.removeAll()   # clears widget values stored from earlier runs, so the defaults below apply
# SAP uses 00000000 for "no date". With ANSI mode on (the Databricks default) that stops the load; with it off the value becomes NULL.
spark.conf.set("spark.sql.ansi.enabled", "false")
import json, traceback
from datetime import datetime
from pyspark.sql import functions as F, Window, Row
dbutils.widgets.text("project_root", "/Workspace/Repos/sap-p2p-medallion")
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("silver_schema", "silver")
dbutils.widgets.text("config_path", "")   # empty = pick silver_config_full.json or silver_config_incremental.json from the config volume by load_mode
dbutils.widgets.text("tables", "ALL")                 # ALL or comma list of Silver table keys
dbutils.widgets.dropdown("load_mode", "full", ["full", "incremental"])
dbutils.widgets.text("overlap_days", "3")             # re-read window for incremental tables
dbutils.widgets.text("run_id", "")
root = dbutils.widgets.get("project_root")

catalog, bz, sv = (dbutils.widgets.get(k) for k in ("catalog", "bronze_schema", "silver_schema"))
load_mode = dbutils.widgets.get("load_mode")
overlap = int(dbutils.widgets.get("overlap_days") or 3)
run_id = dbutils.widgets.get("run_id") or datetime.utcnow().strftime("%Y%m%d%H%M%S")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{sv}_rejects")
cfg_path = dbutils.widgets.get("config_path").strip() or f"/Volumes/{catalog}/config/files/silver_config_{load_mode}.json"
print("Using config:", cfg_path)
cfg = load_config(cfg_path)
sel = dbutils.widgets.get("tables")
names = [k for k, v in cfg["tables"].items() if is_enabled(cfg, v)] if sel == "ALL" else [t.strip() for t in sel.split(",")]

# COMMAND ----------
def run_one(key):
    tbl = cfg["tables"][key]
    started = datetime.utcnow()
    target = silver_name(catalog, sv, tbl["silver_object"])
    lt = "full" if load_mode == "full" else tbl.get("load_type", "full")
    df = build_silver_df(spark, tbl, catalog, bz, run_id)
    inc = tbl.get("incremental", {})
    pk, dcol = inc.get("pk_columns", []), inc.get("date_column")
    rejects = 0
    if tbl.get("assertions", {}).get("on_pk_null") == "quarantine" and pk:
        df, bad = split_pk_nulls(df, pk)
        rejects = bad.count()
        if rejects:
            bad.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.{sv}_rejects.{tbl['silver_object']}")
    exists = table_exists(spark, target)
    if lt == "watermark_delete_insert" and load_mode != "full":
        watermark_delete_insert(spark, df, target, tbl["watermark"], f"{catalog}.audit.watermark", tbl.get("watermark_table_name", key), run_id)
    elif lt == "incremental" and exists:
        if dcol:
            hw = high_watermark(spark, target, dcol)
            if hw is not None:
                df = df.filter(F.col(dcol) >= F.date_sub(F.lit(hw), overlap))
        merge_incremental(spark, df, target, pk)
    else:
        write_full(spark, df, target)
    apply_retention(spark, target, tbl.get("retention"))
    n = spark.table(target).count()
    log_run(spark, catalog, "silver", key, lt, "ok", None, n, run_id, started)
    return {"table": key, "load_type": lt, "rows": n, "quarantined": rejects}

# COMMAND ----------
ok, failed = [], []
for key in names:
    try:
        ok.append(run_one(key))
    except Exception as e:
        failed.append({"table": key, "error": str(e)[:500]})
        try:
            log_run(spark, catalog, "silver", key, load_mode, "failed", run_id=run_id, error=traceback.format_exc())
        except Exception:
            pass
res = {"layer": "silver", "run_id": run_id, "load_mode": load_mode, "ok": ok, "failed": failed}
dbutils.notebook.exit(json.dumps(res))
