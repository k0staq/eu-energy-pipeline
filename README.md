# ⚡ EU Energy Pipeline — Medallion Architecture in Databricks

End-to-end data engineering pipeline processing Eurostat energy datasets through a Bronze → Silver → Gold medallion architecture in Databricks (PySpark + Spark SQL).

---

## Overview

This project demonstrates a **data engineering pipeline** built on the medallion architecture pattern. Three Eurostat energy datasets are ingested, cleaned, and transformed into business-ready analytical tables.

The pipeline processes **684,100 raw records** across three data domains — electricity pricing, energy production balance, and renewable energy adoption — and produces curated Gold-layer tables ready for analytical consumption.

**Focus areas:** Czechia and Slovakia in the EU27 context, with relevance to energy sector analytics (pricing trends, energy mix composition, renewables progress).

---

## Table of Contents

- [Architecture](#architecture)
- [Datasets](#datasets)
- [Pipeline Layers](#pipeline-layers)
- [Key Outputs](#key-outputs)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [How to Run](#how-to-run)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     EUROSTAT (CSV)                          │
│  nrg_pc_204 · nrg_bal_s · nrg_ind_ren                       │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│  BRONZE — Raw Ingestion                                     │
│  • Raw data as-is with metadata columns                     │
│  • _ingested_at timestamp, _source tag                      │
│  • 684,100 total rows                                       │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│  SILVER — Cleaned & Standardized                            │
│  • NULL/invalid value filtering                             │
│  • Type casting (string → double/int)                       │
│  • Unit standardization (GWH only for energy balance)       │
│  • Currency filter (EUR only for price comparability)       │
│  • Geo code → country name lookup join                      │
│  • 137,302 total rows                                       │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│  GOLD — Business-Ready Aggregations                         │
│  • Electricity price trends with period-over-period change  │
│  • Energy mix composition (% share by source)               │
│  • Renewables progress with country ranking                 │
│  • 1,780 total rows                                         │
└─────────────────────────────────────────────────────────────┘
```

---

## Datasets

All data sourced from [Eurostat](https://ec.europa.eu/eurostat/databrowser/):

| Dataset | Description | Key Dimensions |
|---------|-------------|----------------|
| `nrg_pc_204` | Electricity prices for household consumers (bi-annual) | Country, semester, EUR/kWh |
| `nrg_bal_s` | Simplified energy balances | Country, year, energy product, GWh |
| `nrg_ind_ren` | Share of energy from renewable sources | Country, year, percentage |

---

## Pipeline Layers

### Bronze — Raw Ingestion
Loads raw Eurostat CSV imports into Delta tables with no transformations. Adds ingestion metadata (`_ingested_at`, `_source`) for lineage tracking. Mixed dataset in `nrg_pc_204` source filtered by `STRUCTURE_ID`.

| Table | Rows |
|-------|------|
| `bronze_electricity_prices` | 60,480 |
| `bronze_energy_balance` | 620,436 |
| `bronze_renewables_share` | 3,184 |

### Silver — Cleaned & Standardized
Applies data quality filters, type casting, and standardization. Key decisions:
- **Electricity prices:** filtered to EUR currency, band DC (2,500–4,999 kWh), all taxes included — ensures cross-country comparability
- **Energy balance:** filtered to GWH unit only — eliminates TJ/KTOE duplicates
- **Geo lookup:** inner join to EU27 + key countries, mapping codes to full names

| Table | Rows |
|-------|------|
| `silver_electricity_prices` | 1,076 |
| `silver_energy_balance` | 133,730 |
| `silver_renewables_share` | 2,496 |

### Gold — Business Aggregations
Produces three analytical tables using Spark SQL window functions and aggregations:

**`gold_electricity_price_trends`** — Price per country per semester with `LAG` window function for period-over-period % change.

**`gold_energy_mix`** — Primary energy production breakdown by source (Coal, Nuclear, Renewables, Natural Gas, Oil) with percentage shares. Uses latest available year per country.

**`gold_renewables_progress`** — Renewable energy share over time with `FIRST_VALUE` baseline comparison and `RANK` across countries per year.

| Table | Rows |
|-------|------|
| `gold_electricity_price_trends` | 1,076 |
| `gold_energy_mix` | 95 |
| `gold_renewables_progress` | 609 |

---

## Key Outputs

### Czechia — Energy Mix (2024)

| Source | GWh | Share |
|--------|-----|-------|
| Coal | 94,009 | 38.2% |
| Nuclear | 86,198 | 35.0% |
| Renewables | 63,440 | 25.8% |
| Natural Gas | 1,737 | 0.7% |
| Oil | 837 | 0.3% |

### Electricity Price Trend — CZ vs SK vs EU27

| Country | 2021-S1 | 2023-S1 | 2025-S1 | Change (2021→2025) |
|---------|---------|---------|---------|-------------------|
| Czechia | €0.180 | €0.319 | €0.318 | +76.7% |
| Slovakia | €0.158 | €0.182 | €0.189 | +19.6% |
| EU27 | €0.219 | €0.289 | €0.287 | +31.1% |

### Data Quality
- Zero unexpected NULLs in Gold layer (NULLs in `prev_period_price` are expected — first period per country has no prior value)
- Energy mix shares sum to ~100% for all countries
- 29–30 EU countries covered across all Gold tables
- Data freshness: 2024–2025

---

## Tech Stack

- **Databricks Community Edition** — notebook environment & compute
- **PySpark** — data ingestion and Silver transformations
- **Spark SQL** — Gold aggregations with window functions (LAG, RANK, FIRST_VALUE)
- **Delta Lake** — table storage format across all layers

---

## Project Structure

```
eu-energy-pipeline/
│
├── notebooks/
│   ├── 00_exploration.ipynb          # Ad-hoc data discovery queries
│   ├── 01_bronze_ingestion.ipynb     # Raw → Bronze (3 tables)
│   ├── 02_silver_cleaning.ipynb      # Bronze → Silver (cleaning, filtering, joins)
│   ├── 03_gold_aggregations.ipynb    # Silver → Gold (business aggregations)
│   └── 04_data_quality_checks.ipynb  # Completeness, logic & freshness validation
│
├── docs/
│   └── architecture.md            # Pipeline architecture diagram
│
└── README.md
```

---

## How to Run

1. Create a free [Databricks Community Edition](https://community.cloud.databricks.com) account
2. Download CSV datasets from [Eurostat Data Browser](https://ec.europa.eu/eurostat/databrowser/):
   - `nrg_pc_204` — Electricity prices for household consumers
   - `nrg_bal_s` — Simplified energy balances
   - `nrg_ind_ren` — Share of energy from renewable sources
3. Upload CSVs to Databricks via **Catalog → Add Data**
4. Import notebooks and update source table names in `01_bronze_ingestion.py`
5. Run notebooks in order: `01` → `02` → `03` → `04`

---

*This project is designed as a data engineering portfolio piece demonstrating medallion architecture, PySpark/Spark SQL pipeline design, and structured data quality validation.*
