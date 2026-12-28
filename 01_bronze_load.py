# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze load (landing CSV -> Delta, all columns as text)
# MAGIC Each table is set in the config file `bronze_objects.csv`: `table_name, load_type, enabled, primary_key`
# MAGIC (`load_type` = full | incremental, `enabled` = true | false, `primary_key` = SAP key columns separated by `;`, for reference).
# MAGIC * **full**: creates the table if it does not exist, truncates it, then loads every file found (`force` = true, so files loaded before are loaded again).
# MAGIC * **incremental** with a `primary_key`: creates the table if it does not exist, reads only files not loaded before, keeps the latest version of each key and **MERGEs** into Bronze:
# MAGIC   an existing key is **updated** (changed columns are overwritten), a new key is **inserted**. No duplicate keys are created. A file that is uploaded again with the same name is picked up again.
# MAGIC * **incremental** without a `primary_key`: new files are appended with COPY INTO (nothing is loaded twice).
# MAGIC   Files are found in `landing_path` **and in its sub-folders**, so each delivery can go into its own folder (for example `delta_20261229/ekko.csv`).
# MAGIC
# MAGIC Widget `load_mode`: `config` (default) = use the load_type of each table from the config file; `full` or `incremental` = override the config for all selected tables.
# MAGIC
# MAGIC File name = table name: `ekko.csv` (case does not matter). `ekko_20261229.csv` also works.
# MAGIC Optional: `file_name` loads one particular file only.

# COMMAND ----------
import csv, json
from datetime import datetime, timezone
dbutils.widgets.text("catalog", "sap_p2p")
dbutils.widgets.text("bronze_schema", "bronze")
dbutils.widgets.text("landing_path", "/Volumes/sap_p2p/landing/sap")
dbutils.widgets.text("config_path", "/Volumes/sap_p2p/config/files/bronze_objects.csv")
dbutils.widgets.text("objects", "ALL")                      # ALL or comma list, e.g. EKKO,EKPO
dbutils.widgets.dropdown("load_mode", "config", ["config", "incremental", "full"])
dbutils.widgets.dropdown("include_subfolders", "yes", ["yes", "no"])
dbutils.widgets.text("file_name", "")                       # optional: load only this file name, e.g. ekko.csv
dbutils.widgets.text("run_id", "")

now = lambda: datetime.now(timezone.utc).replace(tzinfo=None)
catalog, schema = dbutils.widgets.get("catalog"), dbutils.widgets.get("bronze_schema")
landing = dbutils.widgets.get("landing_path").rstrip("/")
load_mode = dbutils.widgets.get("load_mode")
subfolders = dbutils.widgets.get("include_subfolders") == "yes"
only_file = dbutils.widgets.get("file_name").strip().lower()
run_id = dbutils.widgets.get("run_id") or now().strftime("%Y%m%d%H%M%S")

plan, pks = {}, {}                                          # table name -> load type | primary key
with open(dbutils.widgets.get("config_path"), newline="") as fh:
    for row in csv.DictReader(fh):
        name = row["table_name"].strip().lower()
        if not name or row.get("enabled", "true").strip().lower() != "true":
            continue                                        # enabled = false -> table is skipped
        plan[name] = row.get("load_type", "incremental").strip().lower()
        pks[name] = (row.get("primary_key") or "").strip()
sel = dbutils.widgets.get("objects")
if sel.strip().upper() != "ALL":
    want = {o.strip().lower() for o in sel.split(",") if o.strip()}
    plan = {n: t for n, t in plan.items() if n in want}
if load_mode != "config":                                   # widget overrides the config for every selected table
    plan = {n: load_mode for n in plan}
bad = [f"{n}={t}" for n, t in plan.items() if t not in ("full", "incremental")]
assert not bad, f"load_type must be full or incremental: {bad}"
objs = list(plan)

n_full = sum(t == "full" for t in plan.values())
print(f"load_mode widget: {load_mode} | folder: {landing} | sub-folders: {subfolders} | tables: {len(objs)} (full: {n_full}, incremental: {len(objs) - n_full})")
if n_full:
    print("NOTE: tables with load type full are TRUNCATED and reloaded from every file found.")

# COMMAND ----------
def folders_to_scan():
    """The landing folder, plus its direct sub-folders when include_subfolders = yes."""
    out = [landing]
    if subfolders:
        for e in dbutils.fs.ls(landing):
            if e.name.endswith("/"):
                out.append(f"{landing}/{e.name.rstrip('/')}")
    return out

def files_for(obj, listing):
    """listing = {folder: [file names]}. Returns {folder: [matching file names]} for one table."""
    o = obj.lower()
    found = {}
    for folder, names in listing.items():
        hit = [n for n in names
               if n.lower().endswith(".csv")
               and (n.lower() == o + ".csv" or n.lower().startswith(o + "_"))
               and (not only_file or n.lower() == only_file)]
        if hit:
            found[folder] = hit
    return found

_ls = {f: [e for e in dbutils.fs.ls(f) if not e.name.endswith("/")] for f in folders_to_scan()}
listing = {f: [e.name for e in es] for f, es in _ls.items()}
mtimes = {f"{f}/{e.name}": int(e.modificationTime) for f, es in _ls.items() for e in es}     # file path -> last modified (ms)
print({f: len(n) for f, n in listing.items()})

# COMMAND ----------
def count(target):
    """Row count; 0 for a table that does not exist yet or has no columns yet (a new table before its first COPY INTO)."""
    if not spark.catalog.tableExists(target):
        return 0
    try:
        return spark.table(target).count()
    except Exception as e:
        if "DELTA_READ_TABLE_WITHOUT_COLUMNS" in str(e):
            return 0
        raise

from pyspark.sql import functions as F, Window
FILE_LOG = f"{catalog}.audit.bronze_file_log"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.audit")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {FILE_LOG}
              (table_name string, file_path string, file_mtime bigint, run_id string, loaded_at timestamp, rows_in_file bigint)""")

def has_columns(target):
    try:
        return spark.catalog.tableExists(target) and len(spark.table(target).columns) > 0
    except Exception:
        return False

def merge_load(obj, target, found, pk):
    """Incremental load with a primary key: new files -> latest row per key -> MERGE (update existing keys, insert new keys).
    Returns None when the files do not contain every primary key column (the caller then falls back to COPY INTO)."""
    from delta.tables import DeltaTable
    done = {(r.file_path, r.file_mtime) for r in spark.table(FILE_LOG).filter(F.col("table_name") == obj).collect()}
    files = sorted(((f"{folder}/{n}", mtimes[f"{folder}/{n}"]) for folder, names in found.items() for n in names),
                   key=lambda x: (x[1], x[0]))                      # oldest file first, so the newest file wins
    pending = [(p, m) for p, m in files if (p, m) not in done]
    if not pending:
        return {"inserted": 0, "updated": 0, "files": 0, "total": count(target)}
    order = F.create_map(*[x for i, (p, _) in enumerate(pending) for x in (F.lit(p), F.lit(i))])
    df = (spark.read.option("header", "true").option("inferSchema", "false").option("encoding", "UTF-8")
          .csv([p for p, _ in pending]).select("*", F.col("_metadata.file_path").alias("_source_file")))
    df = df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])
    missing = [c for c in pk if c not in df.columns]
    if missing:
        print(f"{obj}: primary key column(s) {missing} not in the file -> loaded with COPY INTO (append) instead")
        return None
    df = (df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_run_id", F.lit(run_id))
            .withColumn("_file_order", order[F.regexp_replace("_source_file", "^dbfs:", "")])
            .withColumn("_row_id", F.monotonically_increasing_id()))
    src_rows = df.count()
    w = Window.partitionBy(*[F.col(c) for c in pk]).orderBy(F.col("_file_order").desc(), F.col("_row_id").desc())
    latest = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "_file_order", "_row_id")
    if not has_columns(target):
        spark.sql(f"DROP TABLE IF EXISTS {target}")
        latest.write.format("delta").saveAsTable(target)
        inserted, updated = latest.count(), 0
    else:
        tcols = spark.table(target).columns                     # schema check (serverless has no autoMerge setting)
        newcols = [c for c in latest.columns if c not in tcols]
        if newcols:                                             # a column that is new in the file is added to the table
            spark.sql(f"ALTER TABLE {target} ADD COLUMNS (" + ", ".join(f"`{c}` STRING" for c in newcols) + ")")
        for c in tcols:                                         # a column the file does not have is filled with NULL
            if c not in latest.columns:
                latest = latest.withColumn(c, F.lit(None).cast("string"))
        cond = " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in pk)
        (DeltaTable.forName(spark, target).alias("t").merge(latest.alias("s"), cond)
            .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        m = DeltaTable.forName(spark, target).history(1).collect()[0]["operationMetrics"]
        inserted, updated = int(m.get("numTargetRowsInserted", 0)), int(m.get("numTargetRowsUpdated", 0))
    now_ts = now()
    spark.createDataFrame([(obj, p, m, run_id, now_ts, None) for p, m in pending],
                          "table_name string, file_path string, file_mtime long, run_id string, loaded_at timestamp, rows_in_file long"
                          ).write.mode("append").saveAsTable(FILE_LOG)
    return {"inserted": inserted, "updated": updated, "files": len(pending), "total": count(target), "source_rows": src_rows}

results = []
for obj in objs:
    mode = plan[obj]                                       # full | incremental, from the config file (or the widget override)
    started = now()
    target = f"{catalog}.{schema}.{obj.lower()}"
    found = files_for(obj, listing)
    if not found:
        results.append({"object": obj, "status": "no_files", "load_type": mode})
        continue
    try:
        pk = [c for c in pks.get(obj, "").split(";") if c]
        if mode == "incremental" and pk:                      # incremental + primary key -> MERGE (update changed keys, insert new keys)
            r = merge_load(obj, target, found, pk)
            if r is not None:
                results.append({"object": obj, "status": "ok", "load_type": mode, "rows_added": r["inserted"],
                                "rows_updated": r["updated"], "rows_total": r["total"]})
                spark.createDataFrame([(run_id, "bronze", obj, mode, "ok", None, r["inserted"] + r["updated"], started, now(), None)],
                    "run_id string, layer string, table_name string, load_type string, status string, rows_read long, rows_written long, started_at timestamp, ended_at timestamp, error string"
                ).write.mode("append").saveAsTable(f"{catalog}.audit.pipeline_run_log")
                continue
        spark.sql(f"CREATE TABLE IF NOT EXISTS {target}")
        if mode == "full":
            spark.sql(f"TRUNCATE TABLE {target}")              # full load = truncate, then load every file again
        before = count(target)
        copy_opts = "'mergeSchema' = 'true'" + (", 'force' = 'true'" if mode == "full" else "")   # force = reload files that were loaded before
        for folder, names in found.items():                    # one COPY INTO per folder
            file_list = ", ".join(f"'{n}'" for n in names)
            spark.sql(f"""COPY INTO {target}
                FROM (SELECT *, current_timestamp() AS _ingested_at, '{run_id}' AS _run_id,
                             _metadata.file_path AS _source_file FROM '{folder}')
                FILEFORMAT = CSV
                FILES = ({file_list})
                FORMAT_OPTIONS ('header' = 'true', 'inferSchema' = 'false', 'encoding' = 'UTF-8', 'mergeSchema' = 'true')
                COPY_OPTIONS ({copy_opts})""")
        after = count(target)
        added = after - before if mode == "incremental" else after
        results.append({"object": obj, "status": "ok", "load_type": mode, "rows_added": added, "rows_updated": 0, "rows_total": after})
        spark.createDataFrame([(run_id, "bronze", obj, mode, "ok", None, added, started, now(), None)],
            "run_id string, layer string, table_name string, load_type string, status string, rows_read long, rows_written long, started_at timestamp, ended_at timestamp, error string"
        ).write.mode("append").saveAsTable(f"{catalog}.audit.pipeline_run_log")
    except Exception as e:
        results.append({"object": obj, "status": "failed", "load_type": mode, "error": str(e)[:500]})

# COMMAND ----------
for r in results:
    if r["status"] != "no_files":
        print(r)
failed = [r for r in results if r["status"] == "failed"]
no_files = [r["object"] for r in results if r["status"] == "no_files"]
loaded = [r for r in results if r["status"] == "ok"]
print(f"loaded: {len(loaded)} tables | new rows: {sum(r['rows_added'] for r in loaded)} | updated rows: {sum(r.get('rows_updated', 0) for r in loaded)} | no files: {len(no_files)} | failed: {len(failed)}")
dbutils.notebook.exit(json.dumps({"layer": "bronze", "run_id": run_id, "load_mode": load_mode, "ok": len(loaded),
                                  "no_files": len(no_files), "failed": failed}))
