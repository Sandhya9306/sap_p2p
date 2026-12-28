# Databricks notebook source
# MAGIC %md
# MAGIC # 90 - Orchestrator (notebook-run-from-notebook pattern)
# MAGIC Calls the layer notebooks with `dbutils.notebook.run(path, timeout, arguments)` and stops the pipeline if a layer reports failures.
# MAGIC Silver tables run in parallel (they are independent). Gold runs wave by wave, one notebook per table (notebooks/gold/<table>): all dimensions, then facts in dependency order.
# MAGIC
# MAGIC `layers`: any of `bronze,silver,gold` (comma list). `load_mode`: `full` for the first load or a reset, `incremental` for daily runs.

# COMMAND ----------
import json
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
dbutils.widgets.text("project_root", "/Workspace/Repos/sap-p2p-medallion")
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.text("layers", "bronze,silver,gold")
dbutils.widgets.dropdown("load_mode", "incremental", ["full", "incremental"])
dbutils.widgets.text("timeout_seconds", "7200")
dbutils.widgets.text("max_parallel", "6")
dbutils.widgets.text("overlap_days", "3")
dbutils.widgets.text("client", "200")
root = dbutils.widgets.get("project_root")
common = {"project_root": root, "catalog": dbutils.widgets.get("catalog"), "load_mode": dbutils.widgets.get("load_mode"),
          "run_id": datetime.utcnow().strftime("%Y%m%d%H%M%S"), "overlap_days": dbutils.widgets.get("overlap_days")}
timeout = int(dbutils.widgets.get("timeout_seconds"))
par = int(dbutils.widgets.get("max_parallel"))
layers = [x.strip() for x in dbutils.widgets.get("layers").split(",")]
nb = f"{root}/notebooks"

def call(path, args):
    raw = dbutils.notebook.run(path, timeout, {**common, **args})
    out = json.loads(raw) if raw else {"layer": "gold"}
    if out.get("failed"):
        raise RuntimeError(f"{out['layer']} failures: {json.dumps(out['failed'])[:1500]}")
    return out

# COMMAND ----------
summary = {}
if "bronze" in layers:
    summary["bronze"] = call(f"{nb}/01_bronze_load", {"load_mode": "config", "config_path": f"/Volumes/{common['catalog']}/config/files/bronze_objects.csv",
                                                      "landing_path": f"/Volumes/{common['catalog']}/landing/sap"})
if "silver" in layers:
    cfg = json.load(open(f"{root}/config/silver_transform_config.json"))
    keys = [k for k, v in cfg["tables"].items() if (cfg["global_enabled"] if cfg["global_enabled"] is not None else v["enabled"])]
    chunks = [keys[i::par] for i in range(par) if keys[i::par]]
    with ThreadPoolExecutor(max_workers=par) as ex:
        runs = list(ex.map(lambda c: call(f"{nb}/02_silver_transform", {"tables": ",".join(c)}), chunks))
    summary["silver"] = {"tables_ok": sum(len(r["ok"]) for r in runs)}
if "gold" in layers:
    # one PySpark notebook per Gold table (notebooks/gold/<table>); each creates its table if it does not exist, then MERGEs
    waves = json.load(open(f"{root}/config/gold_load_order.json"))["waves"]
    gold_args = {"catalog": common["catalog"], "load_mode": common["load_mode"], "run_id": common["run_id"], "overlap_days": common["overlap_days"]}
    done = []
    for i, wave in enumerate(waves):
        with ThreadPoolExecutor(max_workers=par) as ex:
            list(ex.map(lambda t: dbutils.notebook.run(f"{nb}/gold/{t}", timeout, gold_args), wave))
        done.append({"wave": i, "tables": wave})
    summary["gold"] = done
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
