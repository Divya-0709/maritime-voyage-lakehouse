-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 06 · Analysis queries
-- MAGIC
-- MAGIC Questions a commercial or sustainability colleague might ask, answered from the gold layer.
-- MAGIC Each query can be turned into a visualisation (click **+** above a result) or added to a
-- MAGIC **Dashboard**. If you used a catalog other than `workspace`, change the next line.

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

-- MAGIC %md ### 1. Which vessels earn the most per day (TCE), and how efficient are they?

-- COMMAND ----------

SELECT vessel_name,
       segment,
       COUNT(*)                              AS voyages,
       ROUND(AVG(tce_usd_per_day))           AS avg_tce_usd_per_day,
       ROUND(AVG(eeoi_g_co2_per_t_nm), 2)    AS avg_eeoi,
       ROUND(SUM(co2_t))                     AS total_co2_t
FROM gold.fct_voyage_performance
GROUP BY vessel_name, segment
ORDER BY avg_tce_usd_per_day DESC;

-- COMMAND ----------

-- MAGIC %md ### 2. Monthly trend by segment: revenue, bunker cost, TCE and emissions

-- COMMAND ----------

SELECT month, segment, voyages_completed, revenue_usd, bunker_cost_usd, avg_tce_usd_per_day, co2_t, avg_eeoi
FROM gold.agg_fleet_monthly
ORDER BY month, segment;

-- COMMAND ----------

-- MAGIC %md ### 3. Which trade routes are most profitable?

-- COMMAND ----------

SELECT load_port || ' → ' || discharge_port AS route,
       segment,
       COUNT(*)                         AS voyages,
       ROUND(AVG(voyage_days), 1)       AS avg_days,
       ROUND(AVG(tce_usd_per_day))      AS avg_tce_usd_per_day,
       ROUND(AVG(fuel_mt_per_1000nm), 1) AS fuel_mt_per_1000nm
FROM gold.fct_voyage_performance
GROUP BY ALL
ORDER BY avg_tce_usd_per_day DESC;

-- COMMAND ----------

-- MAGIC %md ### 4. How much does bad weather cost in fuel?

-- COMMAND ----------

SELECT d.segment,
       f.is_bad_weather,
       COUNT(*)                        AS days_at_sea,
       ROUND(AVG(f.fuel_total_mt), 1)                            AS avg_fuel_mt_per_day,
       ROUND(AVG(f.speed_kn), 1)                                 AS avg_speed_kn,
       ROUND(100 * SUM(f.fuel_total_mt) / SUM(f.distance_nm), 2) AS fuel_mt_per_100nm
FROM gold.fct_vessel_daily f
JOIN gold.dim_vessel d USING (vessel_id)
GROUP BY ALL
ORDER BY d.segment, f.is_bad_weather;

-- COMMAND ----------

-- MAGIC %md ### 5. Data health: what is still in quarantine, and why?

-- COMMAND ----------

SELECT source, failed_rules, COUNT(*) AS records, MIN(_source_file) AS example_file
FROM silver.quarantine
GROUP BY ALL
ORDER BY records DESC;

-- COMMAND ----------

-- MAGIC %md ### 6. Data quality history: did every pipeline run pass?

-- COMMAND ----------

SELECT run_id,
       MIN(checked_at)                                                 AS run_at,
       COUNT_IF(status = 'PASS')                                       AS passed,
       COUNT_IF(status = 'FAIL' AND severity = 'warn')                 AS warnings,
       COUNT_IF(status = 'FAIL' AND severity = 'error')                AS errors
FROM ops.dq_results
GROUP BY run_id
ORDER BY run_at DESC;

-- COMMAND ----------

-- MAGIC %md ### 7. Lineage: which file did each voyage version come from?

-- COMMAND ----------

SELECT voyage_id, status, last_updated_ts, _source_file
FROM silver.voyages
ORDER BY voyage_id
LIMIT 20;
