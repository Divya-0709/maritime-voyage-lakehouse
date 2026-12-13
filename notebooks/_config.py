# Databricks notebook source
# MAGIC %md
# MAGIC # Shared configuration and helpers
# MAGIC
# MAGIC Every pipeline notebook runs this first with `%run ./_config`.
# MAGIC It holds the names of the catalog, schemas, volume and source folders, plus
# MAGIC four helpers that every layer uses:
# MAGIC
# MAGIC | Helper | What it does |
# MAGIC | --- | --- |
# MAGIC | `ingest_to_bronze(source)` | Loads only **new** files from the landing volume into a bronze table (Auto Loader, or a batch fallback) |
# MAGIC | `apply_rules(df, rules)` | Splits rows into **good** and **bad**, and records which rules each bad row broke |
# MAGIC | `upsert(df, table, keys)` | `MERGE` into a Delta table, so re-running never creates duplicates |
# MAGIC | `overwrite_table(df, table, comment)` | Rebuilds a gold table and documents it in Unity Catalog |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window

# Widgets = notebook parameters. A Databricks Job can pass different values.
dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.dropdown("ingest_mode", "autoloader", ["autoloader", "batch"], "Ingest mode")

CATALOG = dbutils.widgets.get("catalog")
INGEST_MODE = dbutils.widgets.get("ingest_mode")

# One schema per layer of the medallion architecture.
LANDING, BRONZE, SILVER, GOLD, OPS = "landing", "bronze", "silver", "gold", "ops"
VOLUME = "files"

RAW_ROOT = f"/Volumes/{CATALOG}/{LANDING}/{VOLUME}"   # Unity Catalog volume
SOURCE_DIR = f"{RAW_ROOT}/source"                     # where source systems drop files
CHECKPOINT_DIR = f"{RAW_ROOT}/_checkpoints"           # Auto Loader bookkeeping

# Every source feeding the lakehouse: internal systems and external providers.
SOURCES = {
    "vessels":       {"format": "csv",  "origin": "internal", "system": "Fleet master data"},
    "voyages":       {"format": "json", "origin": "internal", "system": "Commercial / voyage management system"},
    "noon_reports":  {"format": "csv",  "origin": "internal", "system": "Daily reports sent by each vessel at noon"},
    "ports":         {"format": "csv",  "origin": "external", "system": "Port reference data (UN/LOCODE style)"},
    "bunker_prices": {"format": "csv",  "origin": "external", "system": "Market fuel (bunker) prices by hub"},
}

# Keep all timestamps in UTC so vessels in different time zones line up.
spark.conf.set("spark.sql.session.timeZone", "UTC")


def tbl(schema, name):
    """Three-part Unity Catalog name: catalog.schema.table"""
    return f"{CATALOG}.{schema}.{name}"


def source_path(source):
    return f"{SOURCE_DIR}/{source}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze ingestion
# MAGIC
# MAGIC **Auto Loader** (`cloudFiles`) remembers which files it has already loaded, in a
# MAGIC checkpoint folder. Each run picks up only the new files, then stops
# MAGIC (`availableNow=True`), so it works as a scheduled batch job on serverless compute.
# MAGIC
# MAGIC Bronze keeps data **as it arrived**: every column is text, and two lineage
# MAGIC columns are added (`_source_file`, `_ingested_at`). Nothing is cleaned here, so we
# MAGIC can always reprocess from the original values.

# COMMAND ----------

def _add_lineage(df):
    return (df.withColumn("_source_file", F.col("_metadata.file_path"))
              .withColumn("_ingested_at", F.current_timestamp()))


def _ingest_autoloader(source, target):
    fmt = SOURCES[source]["format"]
    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", fmt)
              .option("cloudFiles.schemaLocation", f"{CHECKPOINT_DIR}/{source}/schema")
              .option("cloudFiles.inferColumnTypes", "false")      # keep raw values as text
              .option("cloudFiles.schemaEvolutionMode", "rescue"))  # unexpected columns go to _rescued_data
    if fmt == "csv":
        reader = reader.option("header", "true")
    stream = _add_lineage(reader.load(source_path(source)))
    query = (stream.writeStream
             .option("checkpointLocation", f"{CHECKPOINT_DIR}/{source}/checkpoint")
             .trigger(availableNow=True)
             .toTable(target))
    query.awaitTermination()


def _ingest_batch(source, target):
    """Fallback without Auto Loader: read all files, skip the ones already in bronze."""
    fmt = SOURCES[source]["format"]
    reader = spark.read.format(fmt)
    reader = reader.option("header", "true") if fmt == "csv" else reader.option("primitivesAsString", "true")
    df = _add_lineage(reader.load(source_path(source)))
    if spark.catalog.tableExists(target):
        already_loaded = spark.table(target).select("_source_file").distinct()
        df = df.join(already_loaded, "_source_file", "left_anti")
    if df.limit(1).count() > 0:
        df.write.mode("append").option("mergeSchema", "true").saveAsTable(target)


def ingest_to_bronze(source):
    target = tbl(BRONZE, f"{source}_raw")
    before = spark.table(target).count() if spark.catalog.tableExists(target) else 0
    if INGEST_MODE == "autoloader":
        _ingest_autoloader(source, target)
    else:
        _ingest_batch(source, target)
    after = spark.table(target).count()
    print(f"{target:<45} +{after - before:>5} new rows   ({after} total)")
    return after - before

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation, upsert and publishing helpers

# COMMAND ----------

def apply_rules(df, rules):
    """
    rules = {"rule_name": "SQL condition that must be TRUE for a good row"}
    Returns (good_rows, bad_rows). Bad rows get a `dq_failures` array listing the
    rules they broke. A NULL result counts as a failure.
    """
    failed = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(name))
              for name, cond in rules.items()]
    checked = df.withColumn("dq_failures", F.array_compact(F.array(*failed)))
    good = checked.filter(F.size("dq_failures") == 0).drop("dq_failures")
    bad = checked.filter(F.size("dq_failures") > 0)
    return good, bad


def latest_per_key(df, keys, order_cols):
    """Keep one row per key: the newest according to order_cols (descending)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def upsert(df, target, keys):
    """Insert new keys, update existing ones (Delta MERGE). Safe to re-run."""
    if not spark.catalog.tableExists(target):
        df.write.saveAsTable(target)
        return
    view = "src_" + target.replace(".", "_")
    df.createOrReplaceTempView(view)
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {target} AS t
        USING {view} AS s
        ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def overwrite_table(df, target, comment=None):
    """Full rebuild of a table (used for small quarantine and gold tables)."""
    (df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(target))
    if comment:
        set_comment(target, comment)


def set_comment(target, comment):
    """Table description shown in Catalog Explorer, so others know what the table is."""
    spark.sql(f"COMMENT ON TABLE {target} IS '{comment.replace(chr(39), '')}'")

print(f"Config loaded: catalog={CATALOG}, ingest_mode={INGEST_MODE}, landing={SOURCE_DIR}")
