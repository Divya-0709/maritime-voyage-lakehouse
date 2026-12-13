# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality checks
# MAGIC
# MAGIC Runs after every load. Each check is a SQL query that returns one number, compared with
# MAGIC a threshold. Results are appended to `ops.dq_results`, so the history of every run is kept.
# MAGIC
# MAGIC - **error** checks protect correctness (duplicate keys, broken references). If any fails,
# MAGIC   the notebook **raises an error**, so the scheduled job shows as failed and alerts its owner.
# MAGIC - **warn** checks flag something to look at (e.g. a high quarantine rate) without stopping the pipeline.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import uuid

S, G = f"{CATALOG}.{SILVER}", f"{CATALOG}.{GOLD}"

CHECKS = [
    # (name, severity, SQL returning one number, rule the number must satisfy)
    ("silver.vessels: vessel_id is unique", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT vessel_id) FROM {S}.vessels", "== 0"),
    ("silver.voyages: voyage_id is unique", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT voyage_id) FROM {S}.voyages", "== 0"),
    ("silver.noon_reports: report_id is unique", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT report_id) FROM {S}.noon_reports", "== 0"),
    ("silver.noon_reports: every report has a known voyage", "error",
     f"SELECT COUNT(*) FROM {S}.noon_reports r LEFT ANTI JOIN {S}.voyages v ON r.voyage_id = v.voyage_id", "== 0"),
    ("silver.voyages: every voyage has a known vessel", "error",
     f"SELECT COUNT(*) FROM {S}.voyages v LEFT ANTI JOIN {S}.vessels x ON v.vessel_id = x.vessel_id", "== 0"),
    ("gold.fct_voyage_performance: voyage_id is unique", "error",
     f"SELECT COUNT(*) - COUNT(DISTINCT voyage_id) FROM {G}.fct_voyage_performance", "== 0"),
    ("gold.fct_voyage_performance: has rows", "error",
     f"SELECT COUNT(*) FROM {G}.fct_voyage_performance", "> 0"),
    ("gold.fct_voyage_performance: every voyage has a bunker price", "error",
     f"SELECT COUNT(*) FROM {G}.fct_voyage_performance WHERE vlsfo_price_usd_mt IS NULL", "== 0"),
    ("gold.fct_vessel_daily: in sync with silver noon reports", "error",
     f"SELECT (SELECT COUNT(*) FROM {S}.noon_reports) - (SELECT COUNT(*) FROM {G}.fct_vessel_daily)", "== 0"),
    ("noon reports: quarantine rate (%)", "warn",
     f"""SELECT ROUND(100.0 * (SELECT COUNT(*) FROM {S}.quarantine WHERE source = 'noon_reports')
                / (SELECT COUNT(*) FROM {S}.noon_reports), 2)""", "<= 2"),
    ("gold.fct_voyage_performance: voyages missing noon reports", "warn",
     f"SELECT COUNT(*) FROM {G}.fct_voyage_performance WHERE data_completeness <> 'COMPLETE'", "== 0"),
    ("gold.fct_voyage_performance: TCE within plausible range", "warn",
     f"SELECT COUNT(*) FROM {G}.fct_voyage_performance WHERE tce_usd_per_day NOT BETWEEN 0 AND 60000", "== 0"),
]

run_id = str(uuid.uuid4())
results = []
for name, severity, sql, rule in CHECKS:
    value = spark.sql(sql).collect()[0][0]
    value = float(value) if value is not None else None
    passed = value is not None and eval(f"{value} {rule}")
    results.append((run_id, name, severity, value, rule, "PASS" if passed else "FAIL"))

result_df = (spark.createDataFrame(results, "run_id string, check_name string, severity string, "
                                            "observed_value double, expectation string, status string")
             .withColumn("checked_at", F.current_timestamp()))
result_df.write.mode("append").saveAsTable(tbl(OPS, "dq_results"))
display(result_df)

# COMMAND ----------

failed_errors = [r[1] for r in results if r[5] == "FAIL" and r[2] == "error"]
warnings = [r[1] for r in results if r[5] == "FAIL" and r[2] == "warn"]
print(f"{len(results) - len(failed_errors) - len(warnings)} passed, {len(warnings)} warnings, {len(failed_errors)} errors")
for w in warnings:
    print("WARN :", w)
if failed_errors:
    raise Exception("Data quality checks failed: " + "; ".join(failed_errors))
