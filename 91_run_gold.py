# Databricks notebook source
# MAGIC %md
# MAGIC # 91 - Run Gold notebooks by name (tag)
# MAGIC Type what you want in the `tables` widget:
# MAGIC
# MAGIC | `tables` value | runs |
# MAGIC |---|---|
# MAGIC | `ALL` | all 16 dimensions, then all 10 facts |
# MAGIC | `DIMS` | the 16 dimensions only |
# MAGIC | `FACTS` | the 10 facts only (run the dimensions first) |
# MAGIC | `dim_vendor,dim_material` | only these notebooks (comma list) |
# MAGIC | `fact_po_order_line` | one fact |
# MAGIC | `dim_vendor*,fact_po*` | names with `*` as a wildcard |
# MAGIC
# MAGIC Selected notebooks always run in the right order: dimensions first, then facts wave by wave.
# MAGIC `gold_folder` = the full workspace path of the folder that holds dim_vendor, dim_date and the other notebooks.

# COMMAND ----------
dbutils.widgets.text("tables", "ALL")
dbutils.widgets.text("gold_folder", "/folder1/gold/sap")
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.dropdown("load_mode", "full", ["full", "incremental"])
dbutils.widgets.text("overlap_days", "3")
dbutils.widgets.text("parallel", "2")            # how many notebooks run at the same time

# COMMAND ----------
import time
from datetime import datetime
from fnmatch import fnmatch
from concurrent.futures import ThreadPoolExecutor

WAVES = [["dim_aging_bucket", "dim_cause", "dim_company_code", "dim_cost_center", "dim_date", "dim_defect", "dim_exchange_rates", "dim_forecast_model", "dim_material", "dim_material_plant", "dim_plant", "dim_shipping_calendar", "dim_storage_allocation", "dim_vendor", "dim_vendor_company_code", "dim_vendor_porg"], ["fact_inspection_lot", "fact_material_movement", "fact_quality_notification"], ["fact_demand_forecast", "fact_material_stock", "fact_po_order_line", "fact_quality_notification_task"], ["fact_projected_stock", "fact_supplier_invoice"], ["fact_ap_payment"]]
ALL_NAMES = [n for wave in WAVES for n in wave]

sel = dbutils.widgets.get("tables").strip()
tags = [t.strip().lower() for t in sel.split(",") if t.strip()]
def picked(name):
    for t in tags:
        if t in ("all", "*"): return True
        if t in ("dims", "dimensions") and name.startswith("dim_"): return True
        if t in ("facts",) and name.startswith("fact_"): return True
        if fnmatch(name, t): return True
    return False

plan = [[n for n in wave if picked(n)] for wave in WAVES]
chosen = [n for wave in plan for n in wave]
unknown = [t for t in tags if t not in ("all", "*", "dims", "dimensions", "facts") and not any(fnmatch(n, t) for n in ALL_NAMES)]
if unknown: print("No notebook matches:", unknown, "| available:", ALL_NAMES)
print(f"Selected {len(chosen)}:", chosen)

gold_folder = dbutils.widgets.get("gold_folder").rstrip("/")
args = {"catalog": dbutils.widgets.get("catalog"), "load_mode": dbutils.widgets.get("load_mode"),
        "overlap_days": dbutils.widgets.get("overlap_days"), "run_id": datetime.utcnow().strftime("%Y%m%d%H%M%S")}
workers = int(dbutils.widgets.get("parallel") or 2)

def run(name):
    t, started = time.time(), datetime.utcnow()
    try:
        dbutils.notebook.run(f"{gold_folder}/{name}", 3600, args)
        return {"notebook": name, "status": "ok", "seconds": round(time.time() - t), "started": started, "ended": datetime.utcnow()}
    except Exception as e:
        return {"notebook": name, "status": "failed", "error": str(e)[:300], "started": started, "ended": datetime.utcnow()}

# COMMAND ----------
results = []
for i, names in enumerate(plan):
    if not names: continue
    with ThreadPoolExecutor(max_workers=workers) as ex:
        part = list(ex.map(run, names))
    results += part
    if any(r["status"] == "failed" for r in part):
        print("A notebook failed, the next wave is not run. Fix it and run again."); break

# COMMAND ----------
# Audit: one row per Gold table in <catalog>.audit.pipeline_run_log (rows_written = rows now in the table)
catalog = args["catalog"]
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.audit.pipeline_run_log (
    run_id STRING, layer STRING, table_name STRING, load_type STRING, status STRING,
    rows_read BIGINT, rows_written BIGINT, started_at TIMESTAMP, ended_at TIMESTAMP, error STRING)""")
log = []
for r in results:
    n = None
    if r["status"] == "ok":
        try: n = spark.table(f"{catalog}.gold.{r['notebook']}").count()
        except Exception: pass
    log.append((args["run_id"], "gold", r["notebook"], args["load_mode"], r["status"], None, n, r["started"], r["ended"], r.get("error")))
if log:
    spark.createDataFrame(log, "run_id string, layer string, table_name string, load_type string, status string, rows_read long, rows_written long, started_at timestamp, ended_at timestamp, error string"
                          ).write.mode("append").saveAsTable(f"{catalog}.audit.pipeline_run_log")

# COMMAND ----------
for r in results: print({k: v for k, v in r.items() if k not in ("started", "ended")})
failed = [r for r in results if r["status"] == "failed"]
print(f"Done: {len(results) - len(failed)} ok, {len(failed)} failed")
import json
dbutils.notebook.exit(json.dumps({"layer": "gold", "run_id": args["run_id"], "ok": len(results) - len(failed),
                                  "failed": [{"notebook": r["notebook"], "error": r.get("error")} for r in failed]}))
