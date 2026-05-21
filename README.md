# Boiler Engineering Pipeline

A data pipeline that turns raw boiler sensor telemetry into engineering and
energy-cost metrics for operational reporting. It integrates a MongoDB
telemetry source with a SQL Server reporting database, computes per-boiler
heat output, gas consumption, water flow, and temperatures, and keeps the
Power BI reporting layer supplied with validated data.

> **Note:** This project is adapted from production work. All connection
> details, infrastructure addresses, and site names have been replaced with
> placeholders. The structure and calculation logic are intact; the code
> will not run without your own MongoDB and SQL Server instances.

---

## The problem

Commercial boiler plants stream sensor data — modulation rates, stage
states, water temperatures, city water readings, and flow — every few
seconds. On its own that feed answers no business question. What operations
and finance actually want to know is *how much heat each boiler produced,
how much gas that burned, and which days the data can be trusted.*

This pipeline is the layer that produces those answers. It extracts the raw
feed, validates it, runs the engineering calculations, models the output
into fact tables, and loads it into SQL Server so the Power BI dashboards
downstream read from accurate, consistent data.

## Architecture

```mermaid
flowchart LR
    A[(MongoDB<br/>raw boiler telemetry)] -->|extract per site / window| B[Python ETL]
    B -->|clean, validate| C[Engineering calculations<br/>ECC / non-ECC]
    C -->|BTU, gas, flow, temps| D[(SQL Server<br/>reporting database)]
    D -->|read| E[Power BI<br/>dashboards & KPIs]
    C -. data-quality + run errors .-> F[(SQL error log)]
```

Extract → Transform → Load, with a separate error log so a single bad site
never stops the batch and every failure is traceable after the fact.

## What it calculates

| Output | Fact table | What it measures |
|--------|-----------|------------------|
| **Water temperatures** | `fact_resampledtemps` | Supply/return and city-water readings, resampled to 15-minute intervals. |
| **Water flow** | `fact_flow` | Instantaneous and cumulative flow, integrated from rate × elapsed time. |
| **BTU & gas** | `fact_btus` | Per-boiler heat output (BTU) and the gas consumption (CCF) needed to produce it, derived from modulation rate or stage state, boiler ratings, and efficiency. |

The BTU/gas calculation is the one that matters for cost: gas consumption
(CCF) is a direct input to energy spend, so the fact table feeds both
engineering performance reporting and operational cost analysis.

## Two site types

Sites run on one of two sensor packages, which expose different raw
columns, so each has its own calculator class:

- **`Engineering_Calcs_ECC`** — sites on the ECC package.
- **`Engineering_Calcs_NonECC`** — sites on the non-ECC package; these run
  an explicit `data_quality()` pass before any calculation.

Both share initialization and error logging through a small base class. The
runner picks the right class per site automatically.

## Data quality & validation

Reporting is only as trustworthy as the data underneath it, so quality
checks are built into the pipeline rather than bolted on:

- **Type validation** — every sensor reading is cast to a numeric type on
  the way in, so malformed values fail loudly instead of corrupting math.
- **Gap and coverage detection** — each day is checked for sparse coverage
  (fewer readings than expected) and for gaps longer than ten minutes.
- **Quality flag for reports** — affected days are written out with a
  `Valid Date` marker, so dashboards and KPIs can include or exclude
  questionable data deliberately instead of by accident.
- **Error log** — extract and calculation failures are written to a SQL
  error log with the site, step, and message, giving an auditable record
  for troubleshooting reporting discrepancies.

## Incremental refresh

The pipeline tracks the last processed timestamp per site in watermark
tables (`btu_calc_ts`, `flow_calc_ts`, `water_temp_ts`). A normal scheduled
refresh only pulls data since the last run, with a two-day buffer to catch
late-arriving telemetry. A backfill mode reprocesses any explicit date range
on demand.

## Project layout

```
boiler-engineering-pipeline/
├── config.py               # loads connection settings from environment
├── database.py             # MongoDB + SQL Server connections, raw extract
├── engineering_calcs.py    # ECC / non-ECC calculation classes
├── run_pipeline.py         # parameterized runner (incremental or backfill)
├── notebooks/
│   └── exploration.ipynb   # interactive scratch notebook
├── requirements.txt
├── .env.example            # template for connection settings
└── .gitignore
```

## Getting started

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Configure connections
cp .env.example .env      # then edit .env with your own values

# 3. Run
python run_pipeline.py --calc all                  # scheduled incremental refresh
python run_pipeline.py --calc btu                   # one calculation only
python run_pipeline.py --calc flow --mode backfill \
    --start 2024-09-10 --end 2024-09-11               # reprocess a date range
```

Running the pipeline requires access to a MongoDB source and a SQL Server
destination with the expected schema (site/boiler reference tables and the
`fact_*` / `*_ts` tables). The `--help` flag lists all options.

## Tech stack

**Python** · **pandas** · **MongoDB** (`pymongo`) · **SQL Server**
(`SQLAlchemy` + `pyodbc`) · **Power BI** (reporting layer)

Skills demonstrated: data pipeline and integration design, NoSQL-to-
relational data integration, applied engineering and energy-cost
calculations, dimensional data modeling for reporting, data validation and
quality monitoring, incremental refresh design, and error logging for
unattended, auditable batch jobs.
