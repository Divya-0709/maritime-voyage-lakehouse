# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold: business-ready marts and features
# MAGIC
# MAGIC Gold is what colleagues actually use. Each table has one clear grain and a description
# MAGIC in Unity Catalog.
# MAGIC
# MAGIC | Table | One row per | Used for |
# MAGIC | --- | --- | --- |
# MAGIC | `dim_vessel` | vessel | Vessel attributes for slicing reports |
# MAGIC | `dim_port` | port | Port names and regions |
# MAGIC | `fct_voyage_performance` | completed voyage | Commercial and emissions KPIs: TCE, bunker cost, CO₂, EEOI |
# MAGIC | `fct_vessel_daily` | vessel per day at sea | Daily speed, fuel and weather |
# MAGIC | `agg_fleet_monthly` | month per segment | Management summary |
# MAGIC | `feat_vessel_efficiency` | vessel per day | Rolling 7-day features for ML (e.g. predicting fuel use) |
# MAGIC
# MAGIC **Enrichment:** internal voyage data is combined with **external** bunker prices, using the
# MAGIC price at the load port on or before departure, and falling back to the Singapore
# MAGIC benchmark when the load port isn't a bunkering hub.
# MAGIC
# MAGIC **Shipping KPIs used:**
# MAGIC - **TCE** (time charter equivalent) = (freight revenue − bunker cost) ÷ voyage days, in USD/day. Simplified: no port costs or commissions.
# MAGIC - **CO₂** = fuel burned × IMO carbon factor (3.114 t CO₂ per t of VLSFO/HFO, 3.206 per t of MGO).
# MAGIC - **EEOI** (Energy Efficiency Operational Indicator) = grams of CO₂ per tonne of cargo per nautical mile. Lower is better.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

CO2_FACTOR = {"vlsfo": 3.114, "mgo": 3.206}   # IMO carbon factors, t CO2 per t fuel
BENCHMARK_PORT = "SGSIN"

vessels = spark.table(tbl(SILVER, "vessels"))
ports = spark.table(tbl(SILVER, "ports"))
voyages = spark.table(tbl(SILVER, "voyages"))
reports = spark.table(tbl(SILVER, "noon_reports"))
prices = spark.table(tbl(SILVER, "bunker_prices"))

# COMMAND ----------

# MAGIC %md ## Dimensions

# COMMAND ----------

dim_vessel = vessels.select(
    "vessel_id", "vessel_name", "vessel_class", "segment", "dwt", "build_year",
    (F.year(F.current_date()) - F.col("build_year")).alias("age_years"), "flag", "ownership")
overwrite_table(dim_vessel, tbl(GOLD, "dim_vessel"), "One row per vessel in the fleet.")

dim_port = ports.select("port_code", "port_name", "country", "region", "latitude", "longitude", "is_bunker_hub")
overwrite_table(dim_port, tbl(GOLD, "dim_port"), "One row per port.")

# COMMAND ----------

# MAGIC %md ## Daily vessel facts

# COMMAND ----------

fct_vessel_daily = reports.select(
    "vessel_id", "voyage_id",
    F.to_date("report_ts").alias("report_date"),
    "speed_kn", "distance_nm", "fuel_vlsfo_mt", "fuel_mgo_mt",
    (F.col("fuel_vlsfo_mt") + F.col("fuel_mgo_mt")).alias("fuel_total_mt"),
    F.round(F.col("fuel_vlsfo_mt") * CO2_FACTOR["vlsfo"] + F.col("fuel_mgo_mt") * CO2_FACTOR["mgo"], 2).alias("co2_t"),
    F.round((F.col("fuel_vlsfo_mt") + F.col("fuel_mgo_mt")) / F.nullif(F.col("distance_nm"), F.lit(0)), 4).alias("fuel_mt_per_nm"),
    "wind_force_bft",
    (F.col("wind_force_bft") >= 7).alias("is_bad_weather"))
overwrite_table(fct_vessel_daily, tbl(GOLD, "fct_vessel_daily"),
                "One row per vessel per day at sea, from validated noon reports.")

# COMMAND ----------

# MAGIC %md ## Voyage performance (internal data enriched with external bunker prices)

# COMMAND ----------

def price_as_of_departure(voy, port_col, prefix):
    """Latest price per fuel grade at a port on or before the departure date (max 30 days old)."""
    v = voy.select("voyage_id", F.col(port_col).alias("port_code"), F.to_date("departure_ts").alias("dep_date"))
    matched = (v.join(prices, "port_code")
                .filter("price_date <= dep_date AND price_date > date_sub(dep_date, 31)"))
    return (matched.groupBy("voyage_id")
                   .pivot("fuel_grade", ["VLSFO", "MGO"])
                   .agg(F.max_by("usd_per_mt", "price_date"))
                   .withColumnRenamed("VLSFO", f"{prefix}_vlsfo")
                   .withColumnRenamed("MGO", f"{prefix}_mgo"))


completed = voyages.filter("status = 'COMPLETED'")
load_port_price = price_as_of_departure(completed, "load_port", "lp")
benchmark_price = price_as_of_departure(completed.withColumn("bench", F.lit(BENCHMARK_PORT)), "bench", "bm")

per_voyage = reports.groupBy("voyage_id").agg(
    F.count("*").alias("noon_reports"),
    F.sum("distance_nm").alias("distance_nm"),
    F.avg("speed_kn").alias("avg_speed_kn"),
    F.sum("fuel_vlsfo_mt").alias("fuel_vlsfo_mt"),
    F.sum("fuel_mgo_mt").alias("fuel_mgo_mt"),
    F.avg("wind_force_bft").alias("avg_wind_bft"),
    F.sum(F.when(F.col("wind_force_bft") >= 7, 1).otherwise(0)).alias("bad_weather_days"))

v = (completed
     .join(per_voyage, "voyage_id", "left")
     .join(load_port_price, "voyage_id", "left")
     .join(benchmark_price, "voyage_id", "left")
     .join(vessels.select("vessel_id", "vessel_name", "vessel_class", "segment"), "vessel_id")
     .join(ports.select(F.col("port_code").alias("load_port"), F.col("region").alias("load_region")), "load_port", "left")
     .join(ports.select(F.col("port_code").alias("discharge_port"), F.col("region").alias("discharge_region")), "discharge_port", "left"))

voyage_days = (F.unix_timestamp("arrival_ts") - F.unix_timestamp("departure_ts")) / 86400
vlsfo_price = F.coalesce("lp_vlsfo", "bm_vlsfo")
mgo_price = F.coalesce("lp_mgo", "bm_mgo")

fct_voyage = (v
    .withColumn("voyage_days", F.round(voyage_days, 2))
    .withColumn("vlsfo_price_usd_mt", vlsfo_price)
    .withColumn("mgo_price_usd_mt", mgo_price)
    .withColumn("bunker_price_source", F.when(F.col("lp_vlsfo").isNotNull(), "LOAD_PORT").otherwise("SINGAPORE_BENCHMARK"))
    .withColumn("revenue_usd", F.round(F.col("cargo_qty_mt") * F.col("freight_rate_usd_mt"), 0))
    .withColumn("fuel_total_mt", F.round(F.col("fuel_vlsfo_mt") + F.col("fuel_mgo_mt"), 1))
    .withColumn("bunker_cost_usd", F.round(F.col("fuel_vlsfo_mt") * vlsfo_price + F.col("fuel_mgo_mt") * mgo_price, 0))
    .withColumn("co2_t", F.round(F.col("fuel_vlsfo_mt") * CO2_FACTOR["vlsfo"] + F.col("fuel_mgo_mt") * CO2_FACTOR["mgo"], 1))
    .withColumn("tce_usd_per_day", F.round((F.col("revenue_usd") - F.col("bunker_cost_usd")) / F.col("voyage_days"), 0))
    .withColumn("fuel_mt_per_1000nm", F.round(F.col("fuel_total_mt") / F.col("distance_nm") * 1000, 1))
    .withColumn("eeoi_g_co2_per_t_nm", F.round(F.col("co2_t") * 1e6 / (F.col("cargo_qty_mt") * F.col("distance_nm")), 2))
    # A noon report is due every day at 12:00 UTC between departure and arrival.
    .withColumn("expected_reports", F.greatest(
        F.datediff(F.to_date("arrival_ts"), F.to_date("departure_ts")) - F.when(F.hour("arrival_ts") < 12, 1).otherwise(0),
        F.lit(1)))
    .withColumn("report_coverage", F.round(F.col("noon_reports") / F.col("expected_reports"), 2))
    .withColumn("data_completeness", F.when(F.col("report_coverage") >= 1, "COMPLETE").otherwise("MISSING_REPORTS"))
    .select("voyage_id", "vessel_id", "vessel_name", "vessel_class", "segment",
            "load_port", "load_region", "discharge_port", "discharge_region", "cargo_type", "cargo_qty_mt",
            "departure_ts", "arrival_ts", "voyage_days", "expected_reports", "noon_reports", "report_coverage", "data_completeness",
            F.round("distance_nm", 0).alias("distance_nm"), F.round("avg_speed_kn", 2).alias("avg_speed_kn"),
            "avg_wind_bft", "bad_weather_days", "freight_rate_usd_mt", "revenue_usd",
            "fuel_total_mt", "vlsfo_price_usd_mt", "mgo_price_usd_mt", "bunker_price_source", "bunker_cost_usd",
            "tce_usd_per_day", "co2_t", "fuel_mt_per_1000nm", "eeoi_g_co2_per_t_nm"))

overwrite_table(fct_voyage, tbl(GOLD, "fct_voyage_performance"),
                "One row per completed voyage: revenue, bunker cost, TCE, fuel, CO2 and EEOI.")

# COMMAND ----------

# MAGIC %md ## Monthly fleet summary

# COMMAND ----------

agg_monthly = (spark.table(tbl(GOLD, "fct_voyage_performance"))
    .withColumn("month", F.date_trunc("month", "arrival_ts").cast("date"))
    .groupBy("month", "segment").agg(
        F.count("*").alias("voyages_completed"),
        F.sum("cargo_qty_mt").alias("cargo_mt"),
        F.sum("revenue_usd").alias("revenue_usd"),
        F.sum("bunker_cost_usd").alias("bunker_cost_usd"),
        F.round(F.avg("tce_usd_per_day"), 0).alias("avg_tce_usd_per_day"),
        F.round(F.sum("co2_t"), 0).alias("co2_t"),
        F.round(F.avg("eeoi_g_co2_per_t_nm"), 2).alias("avg_eeoi"))
    .orderBy("month", "segment"))
overwrite_table(agg_monthly, tbl(GOLD, "agg_fleet_monthly"),
                "One row per month (by arrival date) and segment: voyages, revenue, TCE and emissions.")

# COMMAND ----------

# MAGIC %md ## Features for machine learning
# MAGIC Rolling 7-day behaviour per vessel, plus static vessel attributes. A data scientist
# MAGIC could use this to predict fuel consumption or spot vessels whose efficiency is degrading
# MAGIC (for example, from hull fouling).

# COMMAND ----------

w7 = Window.partitionBy("vessel_id").orderBy("report_date").rowsBetween(-6, 0)
daily = spark.table(tbl(GOLD, "fct_vessel_daily"))

features = (daily
    .withColumn("fuel_mt_7d_avg", F.round(F.avg("fuel_total_mt").over(w7), 2))
    .withColumn("speed_kn_7d_avg", F.round(F.avg("speed_kn").over(w7), 2))
    .withColumn("fuel_mt_per_nm_7d", F.round(F.sum("fuel_total_mt").over(w7) / F.sum("distance_nm").over(w7), 4))
    .withColumn("bad_weather_share_7d", F.round(F.avg(F.col("is_bad_weather").cast("int")).over(w7), 2))
    .withColumn("days_in_window", F.count("*").over(w7))
    .join(spark.table(tbl(GOLD, "dim_vessel")).select("vessel_id", "segment", "dwt", "age_years"), "vessel_id")
    .select(F.col("report_date").alias("feature_date"), "vessel_id", "segment", "dwt", "age_years",
            "fuel_mt_7d_avg", "speed_kn_7d_avg", "fuel_mt_per_nm_7d", "bad_weather_share_7d", "days_in_window",
            F.col("fuel_total_mt").alias("label_fuel_total_mt")))
overwrite_table(features, tbl(GOLD, "feat_vessel_efficiency"),
                "One row per vessel per day: rolling 7-day efficiency features plus the day's fuel as a label.")

# COMMAND ----------

display(spark.table(tbl(GOLD, "fct_voyage_performance"))
        .orderBy(F.desc("tce_usd_per_day"))
        .select("voyage_id", "vessel_name", "segment", "load_port", "discharge_port",
                "voyage_days", "tce_usd_per_day", "co2_t", "eeoi_g_co2_per_t_nm", "bunker_price_source"))

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Next: run **05_data_quality_checks**.
