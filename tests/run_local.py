"""
Runs the Databricks notebooks on a laptop with plain PySpark, to test the logic.

What is different from Databricks (and therefore NOT tested here):
  * Auto Loader -> the notebooks' own `batch` ingest mode is used instead
  * Delta MERGE  -> replaced by an equivalent "replace matching keys" overwrite
  * Unity Catalog volumes/comments -> a local /Volumes folder; COMMENT/VOLUME statements are skipped

Usage:  python tests/run_local.py
"""
import os, re, shutil, sys
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
NB = os.path.join(HERE, "..", "notebooks")
CATALOG = "spark_catalog"
WAREHOUSE = "/tmp/lakehouse_wh"

shutil.rmtree(WAREHOUSE, ignore_errors=True)
shutil.rmtree(f"/Volumes/{CATALOG}", ignore_errors=True)
real_spark = (SparkSession.builder.master("local[2]").appName("local-test")
              .config("spark.sql.warehouse.dir", WAREHOUSE)
              .config("spark.sql.shuffle.partitions", "4")
              .config("spark.ui.enabled", "false").getOrCreate())
real_spark.sparkContext.setLogLevel("ERROR")


class SparkProxy:
    """Forwards everything to Spark, but skips Unity-Catalog-only statements."""
    def __getattr__(self, name):
        return getattr(real_spark, name)

    def sql(self, query, *a, **k):
        q = query.strip().upper()
        if q.startswith("CREATE VOLUME") or q.startswith("COMMENT ON"):
            return None
        query = re.sub(r"\s+COMMENT\s+'[^']*'\s*$", "", query.strip()) if q.startswith("CREATE SCHEMA") else query
        return real_spark.sql(query, *a, **k)


class Widgets:
    def __init__(self, overrides):
        self.values, self.overrides = {}, overrides
    def text(self, name, default, label=None):
        self.values[name] = self.overrides.get(name, default)
    def dropdown(self, name, default, choices, label=None):
        self.values[name] = self.overrides.get(name, default)
    def get(self, name):
        return self.values[name]


class FS:
    def mkdirs(self, path):
        os.makedirs(path, exist_ok=True)


class DBUtils:
    def __init__(self, overrides):
        self.widgets, self.fs = Widgets(overrides), FS()


def local_upsert(df, target, keys):
    """Same result as MERGE: rows with matching keys are replaced, new keys are added."""
    if not real_spark.catalog.tableExists(target):
        df.write.saveAsTable(target)
        return
    keep = real_spark.table(target).join(df.select(*keys), keys, "left_anti")
    merged = keep.unionByName(df.select(*real_spark.table(target).columns))
    tmp = target + "__tmp"
    merged.write.mode("overwrite").saveAsTable(tmp)
    real_spark.sql(f"DROP TABLE {target}")
    real_spark.table(tmp).write.saveAsTable(target)
    real_spark.sql(f"DROP TABLE {tmp}")


def run_notebook(name, **widgets):
    print(f"\n========== {name} {widgets or ''} ==========")
    ns = {"spark": SparkProxy(), "dbutils": DBUtils({"catalog": CATALOG, "ingest_mode": "batch", **widgets}),
          "display": lambda df: df.show(20, truncate=60)}
    src = open(os.path.join(NB, name + ".py")).read()
    for cell in src.split("# COMMAND ----------"):
        lines = [l for l in cell.splitlines() if l.strip() and l.strip() != "# Databricks notebook source"]
        if any("%run ./_config" in l for l in lines):
            exec(open(os.path.join(NB, "_config.py")).read(), ns)
            ns["upsert"] = local_upsert
            continue
        if lines and all(l.startswith("# MAGIC") for l in lines):
            continue  # markdown cell
        exec(cell, ns)
    return ns


def counts(label):
    print(f"\n--- table counts after {label} ---")
    out = {}
    for schema in ["bronze", "silver", "gold"]:
        for t in real_spark.catalog.listTables(f"{CATALOG}.{schema}"):
            n = real_spark.table(f"{CATALOG}.{schema}.{t.name}").count()
            out[f"{schema}.{t.name}"] = n
            print(f"{schema}.{t.name:<28}{n:>6}")
    return out


run_notebook("00_setup")

# Run 1: initial load
run_notebook("01_generate_source_data", batch_id="1")
for nb in ["02_bronze_ingest", "03_silver_transform", "04_gold_marts", "05_data_quality_checks"]:
    run_notebook(nb)
c1 = counts("batch 1")

# Re-run with no new files: nothing should change (idempotent)
for nb in ["02_bronze_ingest", "03_silver_transform", "04_gold_marts"]:
    run_notebook(nb)
c1b = counts("re-run with no new data")
assert c1 == c1b, "Re-running without new data changed the tables!"

# Run 2: new month, late reports, updated voyages, a changed vessel
run_notebook("01_generate_source_data", batch_id="2")
for nb in ["02_bronze_ingest", "03_silver_transform", "04_gold_marts", "05_data_quality_checks"]:
    run_notebook(nb)
c2 = counts("batch 2")

S = f"{CATALOG}.silver"
print("\n--- checks ---")
q = real_spark.table(f"{S}.quarantine").groupBy("source", "failed_rules").count().orderBy("source")
q.show(truncate=False)
fixed = real_spark.table(f"{S}.voyages").filter("cargo_qty_mt > 0").count()
print("voyages in silver:", real_spark.table(f"{S}.voyages").count(),
      "| completed:", real_spark.table(f"{S}.voyages").filter("status='COMPLETED'").count())
assert real_spark.table(f"{S}.quarantine").filter("source='voyages'").count() == 0, "broken voyage should be fixed by batch 2"
real_spark.table(f"{CATALOG}.gold.agg_fleet_monthly").show()
real_spark.table(f"{CATALOG}.ops.dq_results").groupBy("status").count().show()
print("\nALL LOCAL TESTS PASSED")
