# Maritime Voyage Lakehouse on Databricks

![CI](https://github.com/Divya-0709/maritime-voyage-lakehouse/actions/workflows/ci.yml/badge.svg)

An end-to-end **Lakehouse** pipeline for a shipping fleet, built on **Databricks** (Free Edition) with
**Delta Lake**, **Unity Catalog**, **Auto Loader**, **PySpark** and **Databricks Jobs**.

It takes raw files from five internal and external sources, through a **bronze → silver → gold**
(medallion) architecture, into trusted datasets that commercial, operations and sustainability
teams can use: voyage profitability (TCE), bunker cost, fuel efficiency, CO₂ emissions (EEOI), and
machine-learning features.

---

## The business problem

A shipping company runs dry bulk carriers and product tankers. The data needed to answer simple
questions ("Which voyages earned the most per day?", "How much CO₂ did the fleet emit last month?",
"Is this vessel burning more fuel than it should?") is spread across:

| Source | Origin | Format | Content |
| --- | --- | --- | --- |
| Fleet master | internal | CSV | 16 vessels: class, size (DWT), build year, ownership |
| Commercial system | internal | JSON | Voyages: route, cargo, freight rate, departure and arrival; re-sent on every change |
| Noon reports | internal | CSV | Daily report from each ship: position, speed, distance, fuel burned, weather |
| Port reference | external | CSV | Port codes, names, regions, bunkering hubs |
| Bunker prices | external | CSV | Weekly fuel prices (VLSFO, MGO) at four hubs |

The raw data is messy, like real data: duplicate reports, impossible speeds, negative fuel, unknown
vessels, unreadable timestamps, mixed date formats, lower-case codes, late-arriving reports, and
voyages that change status after they were first sent.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[Fleet master CSV]
        A2[Voyages JSON]
        A3[Noon reports CSV]
        A4[Ports CSV - external]
        A5[Bunker prices CSV - external]
    end
    subgraph Landing["landing (UC volume)"]
        L[source/ files]
    end
    subgraph Bronze
        B[5 raw tables<br/>all text + lineage]
    end
    subgraph Silver
        S[typed, validated,<br/>de-duplicated tables]
        Q[quarantine]
    end
    subgraph Gold
        G1[dim_vessel / dim_port]
        G2[fct_voyage_performance]
        G3[fct_vessel_daily]
        G4[agg_fleet_monthly]
        G5[feat_vessel_efficiency]
    end
    O[ops.dq_results]
    Sources --> L -->|Auto Loader<br/>incremental| B -->|clean + validate<br/>MERGE| S
    B -->|failed rules| Q
    S -->|join + enrich<br/>with external prices| Gold
    Gold --> O
    S --> O
```

| Layer | Schema | Rule |
| --- | --- | --- |
| Landing | `landing.files` (volume) | Files exactly as delivered. Never modified. |
| Bronze | `bronze` | One table per source. All columns as text, plus `_source_file` and `_ingested_at`. Append-only. |
| Silver | `silver` | Typed, cleaned, validated, one row per business key. Bad rows go to `silver.quarantine` with the rules they broke. |
| Gold | `gold` | Business-ready tables with one clear grain each, documented in Unity Catalog. |
| Ops | `ops` | Data quality results for every run. |

## Gold tables

| Table | Grain | Highlights |
| --- | --- | --- |
| `dim_vessel` | vessel | Class, segment, DWT, age, ownership |
| `dim_port` | port | Region, bunkering hub flag |
| `fct_voyage_performance` | completed voyage | Revenue, bunker cost (priced from **external** market data), **TCE** (USD/day), fuel per 1,000 nm, **CO₂**, **EEOI**, report coverage |
| `fct_vessel_daily` | vessel × day at sea | Speed, distance, fuel, CO₂, weather |
| `agg_fleet_monthly` | month × segment | Voyages, revenue, average TCE, emissions |
| `feat_vessel_efficiency` | vessel × day | Rolling 7-day features for ML, with the day's fuel as a label |

**KPIs:** TCE = (freight revenue − bunker cost) ÷ voyage days (simplified: no port costs or commissions).
CO₂ uses IMO carbon factors (3.114 t CO₂/t VLSFO, 3.206 t CO₂/t MGO). EEOI = g CO₂ per tonne of cargo per nautical mile.

## Design decisions

| Decision | Why |
| --- | --- |
| **Auto Loader with `availableNow`** | Loads only new files (tracked in a checkpoint), then stops, so it runs as a cheap scheduled batch job on serverless compute. |
| **Bronze keeps everything as text** | Nothing is lost or mis-cast on the way in; silver can always be rebuilt from the original values. |
| **`try_cast` / `try_to_timestamp`** | A bad value becomes NULL and fails a named rule, instead of crashing the whole job. |
| **Named validation rules + quarantine** | Bad rows are kept and explained (`failed_rules`), never silently dropped. |
| **Silver re-reads bronze and `MERGE`s** | Idempotent: re-running changes nothing. Self-healing: a record that failed because its parent hadn't arrived passes once it does. Late data is never skipped. |
| **Latest version wins** | Voyages are de-duplicated on the source system's `last_updated_ts`, so status changes (SAILING → COMPLETED) flow through. |
| **As-of price join with fallback** | Each voyage uses the bunker price at its load port on or before departure, falling back to the Singapore benchmark; `bunker_price_source` says which. |
| **Unity Catalog comments + lineage columns** | Colleagues can find what a table is and where every row came from. |
| **DQ checks with severities** | `error` checks fail the job; `warn` checks are recorded. History is kept in `ops.dq_results`. |
| **Notebook parameters (widgets)** | The same code runs in any catalog or environment. |

## What the test run shows

Two batches are loaded (Jan–Feb 2026, then March 2026 with late and corrected data):

- 1,146 raw noon reports → 1,134 valid in silver, 10 in quarantine (duplicates removed, bad rows explained)
- A voyage that arrived with a negative cargo quantity is quarantined in run 1 (along with its 4 reports), then fixed automatically when the corrected record arrives in run 2
- Late February reports delivered with batch 2 are loaded into the correct days
- Re-running the pipeline without new files leaves every table unchanged
- Average TCE: about $16–19k/day for dry bulk and about $27k/day for tankers. Bad weather costs about 15% more fuel per 100 nm.

## CI/CD

| File | Status | What it does |
| --- | --- | --- |
| `.github/workflows/ci.yml` | **Running** on GitHub Actions | On every push and pull request: compile-checks the notebooks, validates the YAML, and runs the whole pipeline on local Spark (two batches + re-run checks). A broken change fails the build. |
| `databricks.yml` + `jobs/voyage_lakehouse_job.yml` | Reference | Databricks Asset Bundle: the job as code, with `dev` and `prod` targets that differ only in settings such as the catalog. |
| `azure-pipelines.yml` | Reference (not run) | The same flow in Azure DevOps: test on PR → deploy to dev and run the job on merge → approval → deploy to prod with `databricks bundle deploy`. |

## Repository structure

```
maritime-voyage-lakehouse/
├── notebooks/
│   ├── _config.py                  shared settings and helpers (%run by every notebook)
│   ├── 00_setup.py                 schemas + landing volume
│   ├── 01_generate_source_data.py  simulates the five source systems (batch 1 and 2)
│   ├── 02_bronze_ingest.py         Auto Loader → bronze
│   ├── 03_silver_transform.py      clean, validate, de-duplicate, MERGE, quarantine
│   ├── 04_gold_marts.py            dimensions, facts, monthly summary, ML features
│   ├── 05_data_quality_checks.py   checks → ops.dq_results, fails the job on errors
│   └── 06_analysis_queries.sql     business questions for a dashboard
├── jobs/voyage_lakehouse_job.yml   the scheduled job as code
├── tests/run_local.py              runs the notebooks with local PySpark
├── .github/workflows/ci.yml        GitHub Actions CI
├── databricks.yml                  Asset Bundle (dev / prod targets)
├── azure-pipelines.yml             Azure DevOps CI/CD (reference)
└── README.md
```

## How to run

See **the step-by-step guide** (Databricks Free Edition, no credit card, no organisation account). In short:

1. Sign up for Databricks Free Edition and create a **Git folder** from this repository.
2. Run `00_setup`, then `01_generate_source_data` with `batch_id = 1`.
3. Run `02` → `05` (or the job). Explore the tables in **Catalog**.
4. Run `01` with `batch_id = 2`, run the job again, and watch the incremental load, late data and fixes flow through.
5. Open `06_analysis_queries` and build a dashboard.

### Test locally (optional)

```bash
pip install pyspark==4.0.1
python tests/run_local.py
```

The local runner uses the notebooks' `batch` ingest mode instead of Auto Loader, and an equivalent of
`MERGE`, because those are Databricks features.

## Skills demonstrated

Lakehouse / medallion architecture · Delta Lake · Unity Catalog (catalogs, schemas, volumes, comments) ·
Auto Loader incremental ingestion · PySpark transformations and window functions · data validation and
quarantine · idempotent `MERGE` upserts · late-arriving data · combining internal and external data ·
feature engineering · data quality monitoring · Databricks Jobs orchestration · SQL analytics and dashboards

## Next steps

- Rebuild silver and gold as a **Lakeflow Declarative Pipeline** with built-in expectations
- Make `dim_vessel` an **SCD Type 2** dimension, to keep ownership history
- Read only changed bronze rows with **Change Data Feed** once volumes grow
- Deploy the bundle from CI with a service principal (Azure DevOps or GitHub Actions)
