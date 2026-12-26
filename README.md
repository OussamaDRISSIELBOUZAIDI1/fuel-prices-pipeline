# French Fuel Prices Pipeline

[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-in%20development-orange)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-3-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.10-FF694B?logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

An end-to-end data engineering project that ingests, historizes and validates the fuel prices declared
by every major fuel station in France, and turns them into an analytical dashboard on the French retail fuel market:
**price levels, territorial differences, price dynamics and the link with crude oil prices.**

---

## Table of contents

- [Context](#context)
- [Goals and key indicators](#goals-and-key-indicators)
- [Architecture](#architecture)
- [Data sources](#data-sources)
- [Data model](#data-model)
- [Key engineering decisions](#key-engineering-decisions)
- [Tech stack](#tech-stack)
- [Getting started](#getting-started)
- [Roadmap](#roadmap)
- [License and attribution](#license-and-attribution)

---

## Context

French regulations require every fuel station selling more than 500 m³ per year to declare each price
change to the government, which publishes the data as open data. The data is public, but hard to use:

- the **live feed** only exposes the latest price of each station — every earlier change is lost;
- the **full history** lives in yearly XML archives of about **400 MB**, with legacy formats going back to 2007;
- roughly **half of all declarations** re-state an unchanged price, which distorts any naive analysis.

Exploratory analysis of the 2026 data: **~9,800 active stations**, **5.3 M price declarations**,
of which **2.7 M actual price changes**.

## Goals and key indicators

The dashboard is designed for anyone who monitors fuel prices (analysts, local authorities, consumer
associations, journalists). It describes and measures; it does not assess the behaviour of individual stations.

| # | Goal | Question | Example indicators |
|---|---|---|---|
| 1 | Data freshness | How up to date are the declared prices? | Share of recently declared prices, stale prices, unchanged prices while the local market moves |
| 2 | Territorial differences | How do prices vary across areas and road types? | Gap vs. national median by département, local price dispersion, motorway vs. non-motorway gap |
| 3 | Price dynamics | How often, when and by how much do prices change? | Changes per day, change amplitude, hour × weekday heatmap, intraday price cycles |
| 4 | Oil and pump prices | How do pump prices evolve compared with crude oil prices? | Pump price vs. Brent (€/L), response delay to oil price increases and decreases |

19 indicators are defined in total, all computed with shared rules (daily reference price at 12:00, prices
older than 30 days excluded, medians rather than means, motorway and non-motorway stations analysed separately).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Fuel prices<br/>XML / ZIP]
        B[Brent crude<br/>EIA · XLS]
        C[EUR/USD<br/>ECB · REST API]
    end

    subgraph Docker["Docker Compose"]
        D[Python<br/>ingestion]
        E[(PostgreSQL<br/>raw → staging → marts)]
        F[dbt<br/>models & tests]
        G[Evidence.dev<br/>sources & build]
        H{{Apache Airflow<br/>orchestration}}
    end

    I[Static dashboard<br/>public hosting]

    A & B & C --> D --> E
    F <--> E
    E -- read-only on marts --> G --> I
    H -. schedules .-> D & F & G
```

| Pipeline | Airflow DAG | Schedule | Purpose |
|---|---|---|---|
| Live collection | `fuel_live` | Every 10 min | Latest prices from the live feed (freshness) |
| Daily reconciliation | `fuel_daily` | Daily, 06:15 (Paris) | Every price change since the last successful load, from the yearly file (completeness) |
| Oil & exchange rates | *planned* | Daily | Brent price and EUR/USD rate |
| Backfill | *planned* | Manual | Historical archives |

## Data sources

| Source | Content | Format | Refresh | Licence |
|---|---|---|---|---|
| [prix-carburants.gouv.fr](https://www.prix-carburants.gouv.fr/rubrique/opendata/) | Station prices, locations, services, stock-outs | XML in ZIP (ISO-8859-1) | Live feed ~10 min · yearly file daily · archives since 2007 | Licence Ouverte v2.0 (Etalab) |
| [U.S. EIA](https://www.eia.gov/dnav/pet/hist/RBRTED.htm) | Brent crude spot price (USD/barrel), since 1987 | XLS | Weekly | Public domain |
| [European Central Bank](https://data.ecb.europa.eu/) | EUR/USD reference rate | CSV via REST API | Business days | Free reuse with attribution |

## Data model

The warehouse follows a layered approach, with a star schema in the marts layer.

| Layer | Role | Main tables |
|---|---|---|
| **raw** | Data as received — every declaration, deduplicated by primary key | `price_declarations`, `stations`, `load_log`, `brent_daily`, `eurusd_daily` |
| **staging** | Typing, cleaning, enrichment (département, region, road type) | `stg_*` |
| **intermediate** | Business logic: actual price changes, daily reference price | `int_price_changes`, `int_station_daily_price` |
| **marts** | Star schema and dashboard aggregates | `fct_station_daily_price`, `fct_price_change`, `fct_oil_daily`, `dim_station`, `dim_department`, `dim_fuel`, `dim_date`, `agg_*` |

## Key engineering decisions

| Decision | Rationale |
|---|---|
| **Source files over the official API** | Only the files carry price history; the API also labels Paris local time as UTC. |
| **Two collection paths: every 10 min + daily** | The live feed gives freshness (polled at its own publication rhythm, about every 10 min) but only shows the current price, so a station changing twice between two runs is partly missed; the yearly file gives completeness one day later. |
| **Self-healing daily load** | `fuel_daily` resumes from the last successful load minus a one-day lookback window, so a missed day or an outage is caught up on the next run without duplicates. Transient errors (network, source not yet published) are retried by Airflow. |
| **Orchestration separate from logic** | DAGs only call the ingestion package (`fuel_ingestion.cli.run`): the same code runs in Airflow, from the command line and in tests. |
| **Idempotent loads** | Primary key `(station, fuel, timestamp)`: re-running a load never creates duplicates, and both paths merge safely (verified: identical timestamps across sources). |
| **Streaming XML parsing** | Yearly files reach ~400 MB; they are parsed element by element instead of being loaded in memory. |
| **Keep re-declarations in raw** | Unchanged re-declarations are noise for price dynamics but signal for data freshness indicators. |
| **Business logic in dbt, not in the dashboard** | Every indicator is computed once in the warehouse; the dashboard only reads the `marts` schema, which acts as the contract between pipeline and dashboard. |
| **Least-privilege access** | The dashboard connects with a dedicated read-only role limited to the `marts` schema. |
| **Static dashboard built locally** | Evidence queries the warehouse at build time and ships a static site with embedded data, so the public site never needs access to the database. Trade-off of a local warehouse: the build runs on the host, scheduled by Airflow. |

## Tech stack

| Area | Tools |
|---|---|
| Ingestion | Python (requests, xml.etree, psycopg2) |
| Storage | PostgreSQL 16 |
| Transformation & data quality | dbt Core |
| Orchestration | Apache Airflow |
| Environment | Docker, Docker Compose |
| Dashboard | Evidence.dev |
| CI | GitHub Actions |

## Getting started

> [!IMPORTANT]
> The warehouse, the ingestion and the Airflow orchestration are available at this stage. Instructions will be extended as each component lands.

**Prerequisites:** [Docker Desktop](https://www.docker.com/products/docker-desktop/), Git and Python 3.12+.

### 1. Start the warehouse

```bash
git clone https://github.com/OussamaDRISSIELBOUZAIDI1/fuel-prices-pipeline.git
cd fuel-prices-pipeline
cp .env.example .env     # then set your own passwords in .env
docker compose up -d --wait
docker compose ps        # fuel-warehouse should be "healthy"
```

The warehouse is then reachable from the host only, on `localhost:5432`
(database and credentials as defined in `.env`).

| Command | Effect |
|---|---|
| `docker compose stop` | Stops the database, keeps the data |
| `docker compose down` | Removes the container, keeps the data volume |
| `docker compose down -v` | Removes the container **and deletes all data** |

### 2. Load fuel prices

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -e ".[dev]"

fuel-ingest instantane                 # latest price of each station (~10 s)
fuel-ingest annee --since-days 3       # every change of the last 3 days (~3 min)
fuel-ingest archive --year 2025        # a full past year (backfill)
```

Each run downloads the official ZIP into `data/landing/` (kept 7 days), loads it into the `raw` schema
in a single transaction and records the run in `raw.load_log`. Running the same load twice adds nothing.

### 3. Run the pipeline with Airflow

The same `docker compose up -d --wait` also starts Airflow. Open [http://localhost:8080](http://localhost:8080)
and sign in with the admin account defined in `.env`. Two DAGs run on their own:

| DAG | Schedule | What it does |
|---|---|---|
| `fuel_live` | every 10 min | loads the latest price of each station |
| `fuel_daily` | 06:15 (Paris) | catches up every declaration since the last successful load |

<!-- Screenshot: Airflow grid view with several days of successful runs -->
<!-- ![Airflow grid view](docs/images/airflow-grid.png) -->

Each task returns its load summary (declarations read and inserted), visible in the task's XCom tab;
every run is also recorded in `raw.load_log`. The `fuel-ingest` commands above remain available for manual runs.

> [!NOTE]
> Airflow and the warehouse are bound to `127.0.0.1`: nothing is exposed outside your machine.

### 4. Run the tests

```bash
pytest                   # unit tests, plus integration tests when the warehouse is running
ruff check . && ruff format --check .
```

Integration tests run on a throwaway schema and are rolled back: they never touch loaded data.

## Roadmap

- [x] Design: problem statement, data profiling, KPIs, dashboard mock-up, data model
- [x] Project setup: repository, license, PostgreSQL service
- [x] Python ingestion (fuel prices)
- [x] Airflow orchestration (live collection every 10 min, self-healing daily reconciliation)
- [ ] Backfill DAG for past years
- [ ] dbt models, tests and snapshots
- [ ] Oil price and exchange rate ingestion
- [ ] Evidence dashboard (read-only access, static build, public hosting)
- [ ] CI with GitHub Actions (lint, unit tests, dbt build)

## License and attribution

Code released under the [MIT License](LICENSE).

Data remains subject to the licences of its sources: *prix-carburants.gouv.fr* (Licence Ouverte v2.0),
*U.S. Energy Information Administration*, *ECB statistics*. Station names and brands are not part of the
published data; all findings are presented as aggregated indicators.

---

**Author:** Oussama DRISSI EL BOUZAIDI · [GitHub](https://github.com/OussamaDRISSIELBOUZAIDI1)
