# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate source data (simulates the source systems)
# MAGIC
# MAGIC Databricks Free Edition can't reach most of the internet, so instead of downloading
# MAGIC data we **simulate** five sources dropping files into the landing volume, the way a
# MAGIC shipping company's systems would:
# MAGIC
# MAGIC | Source | Origin | Format | What it is |
# MAGIC | --- | --- | --- | --- |
# MAGIC | `vessels` | internal | CSV | Fleet master data (16 vessels: dry bulk and tankers) |
# MAGIC | `voyages` | internal | JSON | Voyage records from the commercial system |
# MAGIC | `noon_reports` | internal | CSV | Daily position, speed, fuel and weather report from each ship |
# MAGIC | `ports` | external | CSV | Port reference data |
# MAGIC | `bunker_prices` | external | CSV | Weekly fuel prices at bunkering hubs |
# MAGIC
# MAGIC **Run it twice:**
# MAGIC - `batch_id = 1` → January–February 2026 (the initial load)
# MAGIC - `batch_id = 2` → March 2026, plus **late** reports for February, **updated** voyages and a **changed** vessel
# MAGIC
# MAGIC The data is deliberately messy (duplicates, impossible values, unknown IDs, mixed
# MAGIC date formats, lower-case codes) so the silver layer has real work to do.
# MAGIC The same seed always produces the same data.

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import csv, json, math, os, random
from datetime import datetime, timedelta

dbutils.widgets.dropdown("batch_id", "1", ["1", "2"], "Batch to generate")
BATCH_ID = int(dbutils.widgets.get("batch_id"))

START = datetime(2026, 1, 1)
BATCH_END = {1: datetime(2026, 3, 1), 2: datetime(2026, 4, 1)}   # exclusive end of each batch window
BATCH_START = {1: START, 2: BATCH_END[1]}

PORTS = [  # code, name, country, region, lat, lon, bunker hub?
    ("SGSIN", "Singapore", "Singapore", "Asia", 1.26, 103.84, True),
    ("CNQDG", "Qingdao", "China", "Asia", 36.07, 120.32, False),
    ("KRPUS", "Busan", "South Korea", "Asia", 35.10, 129.04, False),
    ("JPCHB", "Chiba", "Japan", "Asia", 35.57, 140.08, False),
    ("INMUN", "Mundra", "India", "Asia", 22.74, 69.70, False),
    ("AUNEW", "Newcastle", "Australia", "Oceania", -32.92, 151.78, False),
    ("AEFJR", "Fujairah", "United Arab Emirates", "Middle East", 25.12, 56.36, True),
    ("ZARCB", "Richards Bay", "South Africa", "Africa", -28.80, 32.04, False),
    ("NLRTM", "Rotterdam", "Netherlands", "Europe", 51.95, 4.14, True),
    ("USHOU", "Houston", "United States", "Americas", 29.73, -95.27, True),
    ("BRSSZ", "Santos", "Brazil", "Americas", -23.96, -46.30, False),
]
PORT = {p[0]: p for p in PORTS}

VESSEL_CLASSES = {  # class: (segment, dwt range, base fuel t/day at 12 kn)
    "Supramax": ("DRY_BULK", (56000, 58800), 23.0),
    "Ultramax": ("DRY_BULK", (61000, 64000), 24.0),
    "Kamsarmax": ("DRY_BULK", (80000, 82500), 26.5),
    "MR Tanker": ("TANKER", (47000, 50500), 22.5),
    "LR1 Tanker": ("TANKER", (73000, 76000), 27.0),
}
NAMES = ["Aurora Bay", "Baltic Heron", "Cape Lyra", "Coral Venture", "Delta Kestrel", "Eastern Tern",
         "Fjord Pioneer", "Golden Plover", "Harbor Wren", "Island Petrel", "Jade Osprey", "Kite Horizon",
         "Lunar Gannet", "Marlin Star", "Nordic Swift", "Ocean Albatross"]
CLASS_CYCLE = ["Supramax", "Ultramax", "Kamsarmax", "Supramax", "MR Tanker", "Ultramax", "Kamsarmax", "LR1 Tanker",
               "Supramax", "MR Tanker", "Ultramax", "Kamsarmax", "LR1 Tanker", "Supramax", "MR Tanker", "Ultramax"]
ROUTES = {  # (load port, discharge port, cargo)
    "DRY_BULK": [("AUNEW", "CNQDG", "Coal"), ("BRSSZ", "CNQDG", "Soybeans"), ("ZARCB", "INMUN", "Coal"),
                 ("AUNEW", "JPCHB", "Coal"), ("USHOU", "NLRTM", "Grain"), ("BRSSZ", "NLRTM", "Iron ore")],
    "TANKER": [("AEFJR", "SGSIN", "Gasoil"), ("USHOU", "NLRTM", "Gasoline"), ("SGSIN", "AUNEW", "Jet fuel"),
               ("KRPUS", "SGSIN", "Naphtha"), ("AEFJR", "INMUN", "Gasoil")],
}
MARKET_TCE = {"DRY_BULK": (13000, 22000), "TANKER": (19000, 33000)}   # USD/day the freight market pays


def haversine_nm(a, b):
    lat1, lon1, lat2, lon2 = map(math.radians, (PORT[a][4], PORT[a][5], PORT[b][4], PORT[b][5]))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 3440.065 * math.asin(math.sqrt(h))


def build_world():
    """Builds the full Jan-Mar 2026 history once. Each batch then emits its slice."""
    rng = random.Random(42)
    vessels, voyages, reports = [], [], []
    for i, name in enumerate(NAMES):
        cls = CLASS_CYCLE[i]
        seg, dwt_range, base_fuel = VESSEL_CLASSES[cls]
        v = {"vessel_id": str(9700000 + i * 1373 + 11), "vessel_name": name, "vessel_class": cls, "segment": seg,
             "dwt": rng.randint(*dwt_range), "build_year": rng.randint(2010, 2024), "flag": rng.choice(["SG", "DK", "MH", "PA", "LR"]),
             "ownership": rng.choice(["Owned", "Chartered-in"]), "base_fuel": base_fuel}
        vessels.append(v)
        t = START + timedelta(days=rng.uniform(0, 8))
        n = 0
        while t < BATCH_END[2]:
            load, disch, cargo = rng.choice(ROUTES[seg])
            dist = haversine_nm(load, disch) * 1.18                    # ships don't sail in straight lines
            speed = rng.uniform(11.0, 13.5)
            arrival = t + timedelta(hours=dist / speed)
            n += 1
            qty = int(v["dwt"] * rng.uniform(0.88, 0.97))
            # Freight rate (USD per tonne) = what covers the market daily earnings plus fuel for the trip.
            sea_days = dist / speed / 24
            fuel_cost = v["base_fuel"] * (speed / 12) ** 3 * sea_days * 600
            rate = (rng.uniform(*MARKET_TCE[seg]) * sea_days + fuel_cost) / qty
            voy = {"voyage_id": f"V{v['vessel_id'][-4:]}-{n:02d}", "vessel_id": v["vessel_id"], "load_port": load,
                   "discharge_port": disch, "cargo_type": cargo, "cargo_qty_mt": qty,
                   "freight_rate_usd_mt": round(rate, 2), "departure_ts": t, "arrival_ts": arrival}
            voyages.append(voy)
            day = (t + timedelta(days=1)).replace(hour=12, minute=0, second=0, microsecond=0)
            while day < arrival:
                frac = (day - t) / (arrival - t)
                wind = min(12, max(0, int(rng.gauss(4, 2))))
                bad = wind >= 7
                sp = speed * (rng.uniform(0.86, 0.93) if bad else rng.uniform(0.97, 1.03))
                weather_penalty = rng.uniform(1.35, 1.60) if bad else 1.0     # waves and wind add resistance
                fuel = v["base_fuel"] * (sp / 12) ** 3 * weather_penalty * rng.uniform(0.95, 1.05)
                reports.append({
                    "report_id": f"NR-{voy['voyage_id']}-{day:%Y%m%d}", "vessel_id": v["vessel_id"], "voyage_id": voy["voyage_id"],
                    "report_ts": day,
                    "latitude": round(PORT[load][4] + frac * (PORT[disch][4] - PORT[load][4]), 3),
                    "longitude": round(PORT[load][5] + frac * (PORT[disch][5] - PORT[load][5]), 3),
                    "speed_kn": round(sp, 2), "distance_nm": round(sp * 24, 1),
                    "fuel_vlsfo_mt": round(fuel, 2), "fuel_mgo_mt": round(rng.uniform(0.1, 0.4), 2),
                    "wind_force_bft": wind, "sea_state": min(9, max(0, wind - 1 + rng.randint(-1, 1))),
                })
                day += timedelta(days=1)
            t = arrival + timedelta(days=rng.uniform(2, 5))           # time in port before the next voyage
    return vessels, voyages, reports


VESSELS, VOYAGES, REPORTS = build_world()
print(f"World: {len(VESSELS)} vessels, {len(VOYAGES)} voyages, {len(REPORTS)} noon reports (Jan-Mar 2026)")

# COMMAND ----------

def in_batch(ts, b):
    return BATCH_START[b] <= ts < BATCH_END[b]


def is_late(report_id):
    """About 2% of February reports arrive late: they are only sent with batch 2."""
    return sum(map(ord, report_id)) % 50 == 0


def fmt_ts(ts, rng):
    if ts is None:
        return None
    return ts.strftime("%Y-%m-%dT%H:%M:%S+00:00") if rng.random() < 0.2 else ts.strftime("%Y-%m-%d %H:%M:%S")


def write_csv(source, rows, fields):
    path = f"{source_path(source)}/{source}_batch_{BATCH_ID:03d}.csv"
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows):>5} rows → {path}")


def write_jsonl(source, rows):
    path = f"{source_path(source)}/{source}_batch_{BATCH_ID:03d}.json"
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    print(f"wrote {len(rows):>5} rows → {path}")


rng = random.Random(1000 + BATCH_ID)
cutoff = BATCH_END[BATCH_ID]

# --- vessels: full list in batch 1; batch 2 sends only a changed record -------------
vessel_fields = ["vessel_id", "vessel_name", "vessel_class", "dwt", "build_year", "flag", "ownership"]
if BATCH_ID == 1:
    vessel_rows = [dict(v) for v in VESSELS]
    vessel_rows[3]["vessel_class"] = f"  {vessel_rows[3]['vessel_class'].lower()} "   # messy casing and spaces
    vessel_rows.append(dict(VESSELS[0]))                      # exact duplicate row
else:
    changed = dict(VESSELS[5])
    changed["ownership"] = "Owned" if changed["ownership"] == "Chartered-in" else "Chartered-in"
    vessel_rows = [changed]
write_csv("vessels", vessel_rows, vessel_fields)

# --- voyages: new ones, plus re-sent ones whose status changed ------------------------
voyage_rows = []
for v in VOYAGES:
    if v["departure_ts"] >= cutoff:
        continue
    completed = v["arrival_ts"] < cutoff
    started_this_batch = in_batch(v["departure_ts"], BATCH_ID)
    sailing_at_last_batch = BATCH_ID == 2 and v["departure_ts"] < BATCH_END[1] <= v["arrival_ts"]
    if not (started_this_batch or sailing_at_last_batch):
        continue
    voyage_rows.append({
        "voyage_id": v["voyage_id"], "vessel_id": v["vessel_id"],
        "load_port": v["load_port"].lower() if rng.random() < 0.1 else v["load_port"],
        "discharge_port": v["discharge_port"], "cargo_type": v["cargo_type"],
        "cargo_qty_mt": str(v["cargo_qty_mt"]), "freight_rate_usd_mt": str(v["freight_rate_usd_mt"]),
        "departure_ts": fmt_ts(v["departure_ts"], rng),
        "arrival_ts": fmt_ts(v["arrival_ts"], rng) if completed else None,
        "status": "COMPLETED" if completed else "SAILING",
        "last_updated_ts": fmt_ts(min(v["arrival_ts"], cutoff - timedelta(hours=1)), rng),
    })
if BATCH_ID == 1:
    # A voyage still sailing at the end of batch 1 arrives with a broken cargo quantity.
    # Batch 2 re-sends it with correct values, so it gets fixed automatically.
    broken = next(r for r in voyage_rows if r["status"] == "SAILING")
    broken["cargo_qty_mt"] = "-1"
write_jsonl("voyages", voyage_rows)

# --- noon reports ----------------------------------------------------------------------
report_fields = ["report_id", "vessel_id", "voyage_id", "report_ts", "latitude", "longitude", "speed_kn",
                 "distance_nm", "fuel_vlsfo_mt", "fuel_mgo_mt", "wind_force_bft", "sea_state"]
rows = []
for r in REPORTS:
    if BATCH_ID == 1 and in_batch(r["report_ts"], 1) and not is_late(r["report_id"]):
        rows.append(r)
    if BATCH_ID == 2 and (in_batch(r["report_ts"], 2) or (in_batch(r["report_ts"], 1) and is_late(r["report_id"]))):
        rows.append(r)
rows = [dict(r, report_ts=fmt_ts(r["report_ts"], rng)) for r in rows]
# Deliberate data problems, so the silver layer has something to catch:
off = 0 if BATCH_ID == 1 else 7
rows[5 + off]["fuel_vlsfo_mt"] = -12.4                # negative fuel
rows[17 + off]["speed_kn"] = 38.5                     # impossible speed for a bulk carrier
rows[29 + off]["vessel_id"] = ""                      # missing vessel
rows[41 + off]["vessel_id"] = "9999999"               # vessel not in the fleet
rows[53 + off]["report_ts"] = "N/A"                   # unreadable timestamp
rows.append(dict(rows[64 + off]))                     # the same report sent twice
write_csv("noon_reports", rows, report_fields)

# --- external: ports (once) and weekly bunker prices --------------------------------------
if BATCH_ID == 1:
    port_rows = [dict(zip(["port_code", "port_name", "country", "region", "latitude", "longitude", "is_bunker_hub"], p)) for p in PORTS]
    write_csv("ports", port_rows, list(port_rows[0].keys()))

price_rng = random.Random(7)
prices, level = [], {"VLSFO": 590.0, "MGO": 760.0}
day = START - timedelta(days=START.weekday())                  # Mondays
while day < BATCH_END[2]:
    for g in level:
        level[g] *= price_rng.uniform(0.97, 1.03)
    for code, *_, hub in PORTS:
        if hub:
            for g, base in level.items():
                prices.append({"price_date": f"{day:%Y-%m-%d}", "port_code": code, "fuel_grade": g,
                               "usd_per_mt": round(base * price_rng.uniform(0.96, 1.05), 1)})
    day += timedelta(days=7)
batch_prices = [p for p in prices if BATCH_START[BATCH_ID] - timedelta(days=7) < datetime.strptime(p["price_date"], "%Y-%m-%d") < cutoff]
write_csv("bunker_prices", batch_prices, ["price_date", "port_code", "fuel_grade", "usd_per_mt"])

# COMMAND ----------

# MAGIC %md
# MAGIC ✅ Files are in the landing volume (**Catalog → landing → files → source**).
# MAGIC Next: run **02_bronze_ingest**.
