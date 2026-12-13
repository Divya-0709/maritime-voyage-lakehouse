# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC
# MAGIC Creates the lakehouse structure in Unity Catalog. Run it **once** (running it again is harmless).
# MAGIC
# MAGIC ```
# MAGIC <catalog>                  (default: workspace)
# MAGIC ├── landing   → volume "files": raw files land here, exactly as sent
# MAGIC ├── bronze    → raw tables: one per source, all text, plus lineage columns
# MAGIC ├── silver    → cleaned, typed, validated, de-duplicated tables (+ quarantine)
# MAGIC ├── gold      → business-ready marts and ML features
# MAGIC └── ops       → pipeline operations: data quality results
# MAGIC ```

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

schema_comments = {
    LANDING: "Raw files exactly as delivered by source systems",
    BRONZE: "Raw data loaded as-is from landing files, with lineage columns",
    SILVER: "Cleaned, typed, validated and de-duplicated data",
    GOLD: "Business-ready marts and features for analysts, dashboards and ML",
    OPS: "Pipeline operations: data quality results",
}

for schema, comment in schema_comments.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")
    print(f"schema ready: {CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{LANDING}.{VOLUME} COMMENT 'Landing zone for source files'")
print(f"volume ready: {RAW_ROOT}")

for source in SOURCES:
    dbutils.fs.mkdirs(source_path(source))
    print(f"folder ready: {source_path(source)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Done. Next: run **01_generate_source_data** with `batch_id = 1`.
