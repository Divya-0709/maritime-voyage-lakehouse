# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze: ingest raw files
# MAGIC
# MAGIC Loads every **new** file from the landing volume into one bronze table per source.
# MAGIC
# MAGIC - **Incremental:** Auto Loader keeps a checkpoint of files it has seen. Re-running with no
# MAGIC   new files adds 0 rows.
# MAGIC - **Raw:** all columns are kept as text, exactly as sent. Cleaning happens in silver.
# MAGIC - **Traceable:** every row records the file it came from (`_source_file`) and when it was
# MAGIC   loaded (`_ingested_at`).
# MAGIC - **Schema changes don't break the load:** unexpected new columns are captured in
# MAGIC   `_rescued_data` instead of failing the job.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

new_rows = {source: ingest_to_bronze(source) for source in SOURCES}

# COMMAND ----------

for source, meta in SOURCES.items():
    set_comment(tbl(BRONZE, f"{source}_raw"),
                f"Raw {source} as delivered ({meta['origin']}: {meta['system']}). All columns are text.")

summary = [(s, new_rows[s], spark.table(tbl(BRONZE, f"{s}_raw")).count()) for s in SOURCES]
display(spark.createDataFrame(summary, "source string, rows_added_this_run long, total_rows long"))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Next: run **03_silver_transform**.
