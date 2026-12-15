# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: clean, validate, de-duplicate
# MAGIC
# MAGIC For each source, in dependency order (ports → vessels → bunker prices → voyages → noon reports):
# MAGIC
# MAGIC 1. **Standardise:** trim text, fix casing, convert text to numbers and timestamps
# MAGIC    (`try_cast` / `try_to_timestamp` return NULL instead of failing on bad values).
# MAGIC 2. **De-duplicate:** keep the newest version of each record.
# MAGIC 3. **Validate:** check each row against named rules, including references to other
# MAGIC    tables (e.g. a noon report must belong to a known vessel and voyage).
# MAGIC 4. **Load:** good rows are `MERGE`d into the silver table; bad rows go to
# MAGIC    `silver.quarantine` with the list of rules they broke. Nothing is silently dropped.
# MAGIC
# MAGIC Silver re-reads all of bronze every run. That makes it **self-healing**: a record that
# MAGIC failed yesterday (for example, a report whose voyage hadn't arrived yet) passes
# MAGIC automatically once the missing data arrives, and **late-arriving** data is never skipped.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

quarantined = []   # bad rows from every source, written to silver.quarantine at the end


def to_quarantine(bad_df, source, key_col):
    raw_cols = [c for c in bad_df.columns if c not in ("dq_failures", "_source_file", "_ingested_at")]
    quarantined.append(bad_df.select(
        F.lit(source).alias("source"),
        F.col(key_col).cast("string").alias("record_key"),
        F.array_join("dq_failures", ", ").alias("failed_rules"),
        F.to_json(F.struct(*raw_cols)).alias("record"),
        "_source_file", "_ingested_at",
        F.current_timestamp().alias("quarantined_at"),
    ))


def num(col, kind="double"):
    return F.expr(f"try_cast(trim({col}) AS {kind})")


def ts(col):
    """Accepts '2026-01-05 12:00:00' and '2026-01-05T12:00:00+00:00'."""
    c = F.trim(F.col(col))
    return F.coalesce(F.try_to_timestamp(c, F.lit("yyyy-MM-dd HH:mm:ss")),
                      F.try_to_timestamp(c, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")))


def load(source, good, bad, key_cols, quarantine_key):
    target = tbl(SILVER, source)
    good = good.withColumn("silver_updated_at", F.current_timestamp())
    upsert(good, target, key_cols)
    to_quarantine(bad, source, quarantine_key)
    print(f"{target:<35} good: {good.count():>5}   quarantined: {bad.count():>3}   table total: {spark.table(target).count()}")

# COMMAND ----------

# MAGIC %md ## Ports (external reference data)

# COMMAND ----------

ports = latest_per_key(
    spark.table(tbl(BRONZE, "ports_raw")).select(
        F.upper(F.trim("port_code")).alias("port_code"),
        F.trim("port_name").alias("port_name"),
        F.trim("country").alias("country"),
        F.trim("region").alias("region"),
        num("latitude").alias("latitude"),
        num("longitude").alias("longitude"),
        (F.lower(F.trim("is_bunker_hub")) == "true").alias("is_bunker_hub"),
        "_source_file", "_ingested_at"),
    ["port_code"], ["_ingested_at", "_source_file"])

good, bad = apply_rules(ports, {
    "port_code_format": "port_code RLIKE '^[A-Z]{5}$'",
    "latitude_in_range": "latitude BETWEEN -90 AND 90",
    "longitude_in_range": "longitude BETWEEN -180 AND 180",
})
load("ports", good, bad, ["port_code"], "port_code")

# COMMAND ----------

# MAGIC %md ## Vessels (internal fleet master)

# COMMAND ----------

CLASSES = {"supramax": ("Supramax", "DRY_BULK"), "ultramax": ("Ultramax", "DRY_BULK"),
           "kamsarmax": ("Kamsarmax", "DRY_BULK"), "mr tanker": ("MR Tanker", "TANKER"),
           "lr1 tanker": ("LR1 Tanker", "TANKER")}
class_map = spark.createDataFrame([(k, *v) for k, v in CLASSES.items()], "class_key string, vessel_class string, segment string")

vessels = (spark.table(tbl(BRONZE, "vessels_raw"))
           .withColumn("class_key", F.lower(F.trim("vessel_class")))
           .drop("vessel_class")
           .join(class_map, "class_key", "left")
           .select(
               F.trim("vessel_id").alias("vessel_id"),
               F.initcap(F.trim("vessel_name")).alias("vessel_name"),
               "vessel_class", "segment",
               num("dwt", "int").alias("dwt"),
               num("build_year", "int").alias("build_year"),
               F.upper(F.trim("flag")).alias("flag"),
               F.trim("ownership").alias("ownership"),
               "_source_file", "_ingested_at"))
vessels = latest_per_key(vessels, ["vessel_id"], ["_ingested_at", "_source_file"])

good, bad = apply_rules(vessels, {
    "imo_number_format": "vessel_id RLIKE '^[0-9]{7}$'",
    "known_vessel_class": "vessel_class IS NOT NULL",
    "dwt_positive": "dwt > 0",
    "build_year_plausible": "build_year BETWEEN 1990 AND year(current_date())",
    "ownership_valid": "ownership IN ('Owned', 'Chartered-in')",
})
load("vessels", good, bad, ["vessel_id"], "vessel_id")

# COMMAND ----------

# MAGIC %md ## Bunker prices (external market data)

# COMMAND ----------

known_ports = spark.table(tbl(SILVER, "ports")).select("port_code", F.lit(True).alias("_port_known"))

prices = latest_per_key(
    spark.table(tbl(BRONZE, "bunker_prices_raw")).select(
        F.to_date(F.trim("price_date")).alias("price_date"),
        F.upper(F.trim("port_code")).alias("port_code"),
        F.upper(F.trim("fuel_grade")).alias("fuel_grade"),
        num("usd_per_mt").alias("usd_per_mt"),
        "_source_file", "_ingested_at"),
    ["price_date", "port_code", "fuel_grade"], ["_ingested_at", "_source_file"])
prices = prices.join(known_ports, "port_code", "left")

good, bad = apply_rules(prices, {
    "price_date_valid": "price_date IS NOT NULL",
    "port_known": "_port_known",
    "fuel_grade_valid": "fuel_grade IN ('VLSFO', 'MGO')",
    "price_positive": "usd_per_mt > 0",
})
load("bunker_prices", good.drop("_port_known"), bad.drop("_port_known"),
     ["price_date", "port_code", "fuel_grade"], "port_code")

# COMMAND ----------

# MAGIC %md ## Voyages (internal commercial system)

# COMMAND ----------

known_vessels = spark.table(tbl(SILVER, "vessels")).select("vessel_id", F.lit(True).alias("_vessel_known"))
port_codes = [r.port_code for r in spark.table(tbl(SILVER, "ports")).select("port_code").collect()]

voyages = (spark.table(tbl(BRONZE, "voyages_raw")).select(
    F.trim("voyage_id").alias("voyage_id"),
    F.trim("vessel_id").alias("vessel_id"),
    F.upper(F.trim("load_port")).alias("load_port"),
    F.upper(F.trim("discharge_port")).alias("discharge_port"),
    F.initcap(F.trim("cargo_type")).alias("cargo_type"),
    num("cargo_qty_mt").alias("cargo_qty_mt"),
    num("freight_rate_usd_mt").alias("freight_rate_usd_mt"),
    ts("departure_ts").alias("departure_ts"),
    ts("arrival_ts").alias("arrival_ts"),
    F.upper(F.trim("status")).alias("status"),
    ts("last_updated_ts").alias("last_updated_ts"),
    "_source_file", "_ingested_at"))
# The source system re-sends a voyage whenever it changes: keep the latest version.
voyages = latest_per_key(voyages, ["voyage_id"], ["last_updated_ts", "_ingested_at"])
voyages = voyages.join(known_vessels, "vessel_id", "left")

good, bad = apply_rules(voyages, {
    "voyage_id_present": "voyage_id IS NOT NULL",
    "vessel_known": "_vessel_known",
    "load_port_known": f"load_port IN ({', '.join(repr(p) for p in port_codes)})",
    "discharge_port_known": f"discharge_port IN ({', '.join(repr(p) for p in port_codes)})",
    "cargo_qty_positive": "cargo_qty_mt > 0",
    "freight_rate_positive": "freight_rate_usd_mt > 0",
    "departure_present": "departure_ts IS NOT NULL",
    "status_valid": "status IN ('SAILING', 'COMPLETED')",
    "arrival_matches_status": "(status = 'COMPLETED' AND arrival_ts > departure_ts) OR (status = 'SAILING' AND arrival_ts IS NULL)",
})
load("voyages", good.drop("_vessel_known"), bad.drop("_vessel_known"), ["voyage_id"], "voyage_id")

# COMMAND ----------

# MAGIC %md ## Noon reports (daily report from each vessel)

# COMMAND ----------

valid_voyages = spark.table(tbl(SILVER, "voyages")).select(
    "voyage_id", F.col("vessel_id").alias("_voyage_vessel_id"), F.lit(True).alias("_voyage_known"))

reports = (spark.table(tbl(BRONZE, "noon_reports_raw")).select(
    F.trim("report_id").alias("report_id"),
    F.nullif(F.trim("vessel_id"), F.lit("")).alias("vessel_id"),
    F.trim("voyage_id").alias("voyage_id"),
    ts("report_ts").alias("report_ts"),
    num("latitude").alias("latitude"),
    num("longitude").alias("longitude"),
    num("speed_kn").alias("speed_kn"),
    num("distance_nm").alias("distance_nm"),
    num("fuel_vlsfo_mt").alias("fuel_vlsfo_mt"),
    num("fuel_mgo_mt").alias("fuel_mgo_mt"),
    num("wind_force_bft", "int").alias("wind_force_bft"),
    num("sea_state", "int").alias("sea_state"),
    "_source_file", "_ingested_at"))
#reports = latest_per_key(reports, ["report_id"], ["_ingested_at", "_source_file"])   # same report sent twice
reports = (reports.join(known_vessels, "vessel_id", "left")
                  .join(valid_voyages, "voyage_id", "left"))

good, bad = apply_rules(reports, {
    "report_ts_valid": "report_ts IS NOT NULL",
    "vessel_known": "_vessel_known",
    "voyage_known": "_voyage_known",
    "vessel_matches_voyage": "vessel_id = _voyage_vessel_id",
    "position_valid": "latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180",
    "speed_plausible": "speed_kn BETWEEN 0 AND 25",
    "distance_plausible": "distance_nm BETWEEN 0 AND 600",
    "fuel_non_negative": "fuel_vlsfo_mt >= 0 AND fuel_mgo_mt >= 0",
    "fuel_plausible": "fuel_vlsfo_mt + fuel_mgo_mt < 120",
    "wind_in_beaufort_scale": "wind_force_bft BETWEEN 0 AND 12",
})
helper_cols = ["_vessel_known", "_voyage_known", "_voyage_vessel_id"]
load("noon_reports", good.drop(*helper_cols), bad.drop(*helper_cols), ["report_id"], "report_id")

# COMMAND ----------

# MAGIC %md ## Quarantine
# MAGIC Rebuilt every run from the current bronze data, so it always shows what is **still** failing.

# COMMAND ----------

quarantine = quarantined[0]
for q in quarantined[1:]:
    quarantine = quarantine.unionByName(q)
overwrite_table(quarantine, tbl(SILVER, "quarantine"),
                "Rows that failed validation, with the rules they broke. Rebuilt every run.")

for name, comment in {
    "ports": "Port reference data (external). One row per port.",
    "vessels": "Fleet master data. One row per vessel (IMO number).",
    "bunker_prices": "Weekly bunker fuel prices by hub and grade (external). One row per date, port and grade.",
    "voyages": "Voyages, latest version from the commercial system. One row per voyage.",
    "noon_reports": "Validated daily vessel reports. One row per report.",
}.items():
    set_comment(tbl(SILVER, name), comment)

display(spark.table(tbl(SILVER, "quarantine"))
        .groupBy("source", "failed_rules").count().orderBy("source", F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Next: run **04_gold_marts**.
