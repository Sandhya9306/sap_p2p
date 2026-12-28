# Databricks notebook source
# MAGIC %md
# MAGIC # 95 - Validate and audit report
# MAGIC Run after a load. Checks every layer and writes one row per check to `<catalog>.audit.audit_check_result`.
# MAGIC
# MAGIC | Layer | Checks |
# MAGIC |---|---|
# MAGIC | Bronze | `_source_file`, `_ingested_at`, `_run_id` exist and are filled |
# MAGIC | Silver | `dwh_insert_date`, `dwh_update_date`, `dwh_load_batch_id`, `source_system` exist and are filled; rows in Silver are not more than in Bronze |
# MAGIC | Gold | all 26 tables exist; `dw_insert_timestamp`, `dw_update_timestamp`, `dw_batch_id`, `src_system` exist and are filled; update time is never before insert time; table is not empty |
# MAGIC | Run log | the latest run of each layer has no failed table |
# MAGIC
# MAGIC `PASS` = fine, `WARN` = look at it (for example an empty table), `FAIL` = something is wrong. With `fail_on_error = yes` the notebook stops with an error when any check fails (use that in the job).

# COMMAND ----------
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.dropdown("fail_on_error", "no", ["no", "yes"])
dbutils.widgets.text("run_id", "")
dbutils.widgets.text("silver_config_path", "")     # default: /Volumes/<catalog>/config/files/silver_transform_config.json

# COMMAND ----------
import json
from datetime import datetime
from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog")
run_id = dbutils.widgets.get("run_id") or datetime.utcnow().strftime("%Y%m%d%H%M%S")
cfg_path = dbutils.widgets.get("silver_config_path") or f"/Volumes/{catalog}/config/files/silver_transform_config.json"
show = display if "display" in globals() else (lambda d: d.show(200, False))

GOLD = ["dim_aging_bucket", "dim_cause", "dim_company_code", "dim_cost_center", "dim_date", "dim_defect", "dim_exchange_rates", "dim_forecast_model",
        "dim_material", "dim_material_plant", "dim_plant", "dim_shipping_calendar", "dim_storage_allocation", "dim_vendor", "dim_vendor_company_code",
        "dim_vendor_porg", "fact_ap_payment", "fact_demand_forecast", "fact_inspection_lot", "fact_material_movement", "fact_material_stock",
        "fact_po_order_line", "fact_projected_stock", "fact_quality_notification", "fact_quality_notification_task", "fact_supplier_invoice"]
AUDIT = {"bronze": ["_source_file", "_ingested_at", "_run_id"],
         "silver": ["dwh_insert_date", "dwh_update_date", "dwh_load_batch_id", "source_system"],
         "gold":   ["dw_insert_timestamp", "dw_update_timestamp", "dw_batch_id", "src_system"]}
results = []
def add(layer, obj, check, status, detail=""):
    results.append((run_id, datetime.utcnow(), layer, obj, check, status, str(detail)[:1000]))

def tables_in(schema):
    try:
        return sorted(r["tableName"] for r in spark.sql(f"SHOW TABLES IN {catalog}.{schema}").collect() if not r["isTemporary"])
    except Exception:
        return []

def audit_check(layer, schema, name, ts_pair=None):
    """Existence, audit columns present, audit values filled, insert <= update. Returns the row count or None."""
    full = f"{catalog}.{schema}.{name}"
    if not spark.catalog.tableExists(full):
        add(layer, name, "table exists", "FAIL", "table not found"); return None
    df = spark.table(full)
    cols = {c.lower() for c in df.columns}
    missing = [c for c in AUDIT[layer] if c.lower() not in cols]
    if missing:
        add(layer, name, "audit columns", "FAIL", "missing: " + ", ".join(missing)); return None
    aggs = [F.count(F.lit(1)).alias("n")] + [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in AUDIT[layer]]
    if ts_pair:
        aggs.append(F.sum(F.when(F.col(ts_pair[1]) < F.col(ts_pair[0]), 1).otherwise(0)).alias("update_before_insert"))
        aggs.append(F.max(ts_pair[1]).alias("last_update"))
    r = df.agg(*aggs).collect()[0].asDict()
    n = r["n"]
    if n == 0:
        add(layer, name, "rows", "WARN", "table is empty"); return 0
    nulls = {c: r[f"null_{c}"] for c in AUDIT[layer] if r[f"null_{c}"]}
    add(layer, name, "audit values filled", "FAIL" if nulls else "PASS", f"{n} rows" if not nulls else f"empty values: {nulls}")
    if ts_pair:
        bad = r["update_before_insert"] or 0
        add(layer, name, "update time >= insert time", "FAIL" if bad else "PASS", f"{bad} rows" if bad else f"last update {r['last_update']}")
    return n

# COMMAND ----------
# Bronze
bronze = [t for t in tables_in("bronze")]
bronze_rows = {}
for t in bronze:
    bronze_rows[t] = audit_check("bronze", "bronze", t)
add("bronze", "(all)", "tables found", "PASS" if bronze else "WARN", f"{len(bronze)} tables")

# Silver
silver = tables_in("silver")
silver_rows = {}
for t in silver:
    silver_rows[t] = audit_check("silver", "silver", t, ("dwh_insert_date", "dwh_update_date"))
add("silver", "(all)", "tables found", "PASS" if silver else "WARN", f"{len(silver)} tables")

# Silver vs Bronze row counts (needs the Silver config to know which Bronze table feeds which Silver table)
try:
    cfg = json.load(open(cfg_path))
    for key, v in cfg["tables"].items():
        so, bo = v.get("silver_object"), (v.get("bronze_object") or "").lower()
        if so in silver_rows and bo in bronze_rows and silver_rows[so] is not None and bronze_rows[bo] is not None:
            ok = silver_rows[so] <= bronze_rows[bo]
            add("silver", so, "rows <= bronze rows", "PASS" if ok else "WARN", f"bronze {bronze_rows[bo]} | silver {silver_rows[so]}")
except Exception as e:
    add("silver", "(config)", "bronze vs silver rows", "WARN", f"Silver config not read: {str(e)[:200]}")

# Gold
for t in GOLD:
    audit_check("gold", "gold", t, ("dw_insert_timestamp", "dw_update_timestamp"))
extra = [t for t in tables_in("gold") if t not in GOLD]
if extra:
    add("gold", "(all)", "unexpected tables", "WARN", ", ".join(extra))

# Run log: latest run of each layer
try:
    rl = spark.table(f"{catalog}.audit.pipeline_run_log")
    last = rl.groupBy("layer", "run_id").agg(F.max("ended_at").alias("e")).withColumn("rn", F.row_number().over(
        __import__("pyspark.sql.window", fromlist=["Window"]).Window.partitionBy("layer").orderBy(F.col("e").desc()))).where("rn = 1")
    for r in last.collect():
        bad = rl.where((F.col("run_id") == r["run_id"]) & (F.col("layer") == r["layer"]) & (F.col("status") == "failed")).count()
        add("run log", r["layer"], f"latest run {r['run_id']}", "FAIL" if bad else "PASS", f"{bad} failed tables" if bad else "no failed table")
except Exception as e:
    add("run log", "(all)", "latest run", "WARN", f"run log not read: {str(e)[:200]}")

# COMMAND ----------
schema = "run_id string, checked_at timestamp, layer string, object_name string, check_name string, status string, detail string"
res = spark.createDataFrame(results, schema)
res.write.mode("append").saveAsTable(f"{catalog}.audit.audit_check_result")
summary = res.groupBy("layer", "status").count().orderBy("layer", "status")
show(summary)
show(res.where("status <> 'PASS'").orderBy("layer", "object_name"))

# COMMAND ----------
counts = {r["status"]: r["count"] for r in res.groupBy("status").count().collect()}
print("Audit check:", counts)
if dbutils.widgets.get("fail_on_error") == "yes" and counts.get("FAIL"):
    raise RuntimeError(f"{counts['FAIL']} audit checks failed. See {catalog}.audit.audit_check_result where run_id = '{run_id}'")
dbutils.notebook.exit(json.dumps({"layer": "validate", "run_id": run_id, "checks": counts}))
