# Pipeline Architecture

## Medallion Architecture — EU Energy Pipeline

```
  ┌─────────────────────────────────────────────┐
  │            DATA SOURCES (Eurostat)          │
  │                                             │
  │  nrg_pc_204    nrg_bal_s    nrg_ind_ren     │
  │  (prices)      (balance)    (renewables)    │
  └──────────────────┬──────────────────────────┘
                     │
                     │  CSV upload → Databricks
                     ▼
  ┌─────────────────────────────────────────────┐
  │  BRONZE LAYER                               │
  │                                             │
  │  Raw data, no transformations               │
  │  + _ingested_at timestamp                   │
  │  + _source tag                              │
  │                                             │
  │  bronze_electricity_prices    60,480 rows   │
  │  bronze_energy_balance       620,436 rows   │
  │  bronze_renewables_share       3,184 rows   │
  └──────────────────┬──────────────────────────┘
                     │
                     │  PySpark transformations
                     ▼
  ┌─────────────────────────────────────────────┐
  │  SILVER LAYER                               │
  │                                             │
  │  • NULL/invalid filtering                   │
  │  • Type casting (string → double/int)       │
  │  • Unit filter (GWH only)                   │
  │  • Currency filter (EUR only)               │
  │  • Geo lookup join (code → country name)    │
  │                                             │
  │  silver_electricity_prices     1,076 rows   │
  │  silver_energy_balance       133,730 rows   │
  │  silver_renewables_share       2,496 rows   │
  │  silver_geo_lookup                30 rows   │
  └──────────────────┬──────────────────────────┘
                     │
                     │  Spark SQL aggregations
                     ▼
  ┌─────────────────────────────────────────────┐
  │  GOLD LAYER                                 │
  │                                             │
  │  gold_electricity_price_trends  1,076 rows  │
  │  ├─ LAG() for period-over-period change     │
  │  └─ CZ vs SK vs EU27 comparison             │
  │                                             │
  │  gold_energy_mix                   95 rows  │
  │  ├─ Primary production by source            │
  │  └─ % share (Coal/Nuclear/Renewables/...)   │
  │                                             │
  │  gold_renewables_progress         609 rows  │
  │  ├─ FIRST_VALUE() baseline comparison       │
  │  └─ RANK() country ranking per year         │
  └─────────────────────────────────────────────┘
```

## Data Flow Decisions

| Decision | Rationale |
|----------|-----------|
| EUR only (prices) | Cross-country comparability — NAC and PPS excluded |
| Band DC / 2,500–4,999 kWh | Eurostat standard household consumption band |
| All taxes included (I_TAX) | Reflects actual consumer cost |
| GWH only (energy balance) | Eliminates TJ/KTOE duplicate rows |
| Inner join on geo lookup | Filters to EU27 + NO, UK — excludes aggregates and non-EU |
| SIEC codes C0000X0350-0370, N900H | Correct Eurostat codes for coal and nuclear (verified against CZ known energy mix) |

## Quality Checks (Notebook 04)

- **Completeness:** NULL scan across all Gold columns
- **Business logic:** Energy mix shares sum to ~100% per country
- **Freshness:** Latest data points 2024–2025
- **Coverage:** 29–30 countries across all Gold tables
