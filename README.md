# Global Energy Transition Data Platform

*[Deutsche Version weiter unten / German version further below →](#deutsch)*

An end-to-end geospatial-adjacent data engineering pipeline and warehouse:
two real, independently-published sources (a ~130-metric global energy
dataset and an ISO country/region mapping) land as raw files, get
validated and cleaned, get joined and aggregated into a star schema, and
get loaded into a queryable warehouse behind **two independent
consumers** — a FastAPI REST layer for programmatic access and a
Streamlit dashboard for human reporting — with data-quality checks and
run observability at every stage.

Domain: the global electricity generation mix (coal, gas, oil, nuclear,
hydro, wind, solar, bioenergy) and emissions, for 220 countries, 1990 to
the present. Built to demonstrate **data engineering**, not analysis: the
emphasis is ingestion, validation, idempotent loading, orchestration,
testing, and observability — the dashboard sits on top of that work as a
way to see it, not as the point of the project. It is the sibling project
to the Berlin geospatial data platform, reusing the same medallion
architecture and orchestration primitives against a very different
domain and shape of data (no geometry, no simulated source, two serving
layers instead of one).

## Contents

- [Architecture](#architecture)
- [Project layout](#project-layout)
- [Data sources](#data-sources)
- [Pipeline: bronze → silver → gold](#pipeline-bronze--silver--gold)
- [Data model (star schema)](#data-model-star-schema)
- [Data quality](#data-quality)
- [Orchestration & observability](#orchestration--observability)
- [Serving API](#serving-api)
- [Dashboard](#dashboard)
- [Configuration](#configuration)
- [Running it locally](#running-it-locally)
- [Tests & CI](#tests--ci)
- [Docker & deployment](#docker--deployment)
- [Module reference](#module-reference)
- [Design decisions worth knowing about](#design-decisions-worth-knowing-about-and-their-trade-offs)
- [Roadmap](#roadmap-honest-next-steps-not-implemented)

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A1[OWID energy dataset<br/>~130 metrics · 220 countries · 1990-2025 · GitHub]
        A2[ISO 3166 region mapping<br/>UN geoscheme · GitHub]
    end

    subgraph Bronze [Bronze — raw landing]
        B1[(csv + checksum<br/>skip snapshot if unchanged)]
        B2[(csv + checksum)]
    end

    subgraph Silver [Silver — validated & conformed]
        C1[energy.parquet<br/>country rows only, 1990+]
        C2[regions.parquet]
    end

    subgraph Gold [Gold — star schema + mart]
        D1[dim_country]
        D2[dim_year]
        D3[fact_country_year_energy]
        D4[fact_region_year_summary<br/>generation-weighted]
    end

    E[(Warehouse<br/>DuckDB / Postgres)]
    F[FastAPI<br/>REST API]
    G[Streamlit<br/>reporting dashboard]
    H[Data-quality checks +<br/>run observability]

    A1 --> B1 --> C1 --> D1 & D3
    A2 --> B2 --> C2 --> D1
    D3 --> D4
    D1 & D2 & D3 & D4 --> E
    E --> F
    E --> G
    E --> H --> F
    H --> G
```

Each arrow from Bronze onward is a `task` (retries + structured logging +
timing) inside a `Flow` (`src/orchestration/`), which persists a full run
record — every task's status, duration, and row/summary counts — to
`logs/runs/<run_id>.json`. That's what `/api/runs` serves.

### System / runtime view

The diagram above is the *data flow*; this is the *runtime* — which
process talks to what while the platform is actually running. Three
independent processes never call each other directly — they only ever
meet on disk, through the DuckDB file and the `logs/` directory. This is
one process more than the geospatial sibling project, because here the
dashboard is a second, independent read consumer rather than static files
mounted on the API:

```mermaid
graph TD
    Browser["Browser<br/>(API/docs consumer)"]
    Analyst["Analyst<br/>(dashboard user)"]

    subgraph Proc1 [long-running process — uvicorn]
        API["FastAPI app<br/>src/serving/main.py<br/>single persistent read-only connection"]
    end

    subgraph Proc2 [long-running process — streamlit]
        Dash["Streamlit app<br/>src/dashboard/app.py<br/>own read-only connection, 5-min query cache"]
    end

    subgraph Proc3 [scheduled/one-off process — cron or loop]
        Script["scripts/run_pipeline.py"]
        Flow["Flow: 10 tasks<br/>src/orchestration/flow.py"]
    end

    Sources[("OWID + ISO 3166<br/>GitHub sources")]
    Lake[("data/bronze, data/silver, data/gold<br/>(parquet + raw csv)")]
    DB[("data/warehouse.duckdb<br/>(or Postgres)")]
    Logs[("logs/runs/*, logs/dq/*")]

    Browser -- "HTTP" --> API
    Analyst -- "HTTP" --> Dash
    API -- "read-only SQL" --> DB
    API -- reads --> Logs
    Dash -- "read-only SQL, direct" --> DB
    Dash -- reads --> Logs

    Script --> Flow
    Flow -- fetch --> Sources
    Flow -- "read/write parquet" --> Lake
    Flow -- upsert --> DB
    Flow -- writes --> Logs
```

The three processes share no memory and no network call between them —
only the files on disk. That's deliberate: the API and the dashboard stay
simple and read-only, and the pipeline can be re-run, retried, or moved to
a different scheduler entirely without touching either serving layer.
`docker-compose.yml` models this directly as three services (`api`,
`dashboard`, `scheduler`) against the same mounted volumes.

## Project layout

```
config.py                     central configuration (env vars, paths, source URLs, metric list)
scripts/run_pipeline.py       CLI entry point: ingest -> clean -> aggregate -> load -> quality

src/
  ingestion/                  bronze-layer connectors (one per source)
    energy_data.py               fetch OWID's global energy CSV, checksum-gated
    country_mapping.py           fetch the ISO 3166 region-mapping CSV
  transform/                  bronze -> silver -> gold
    clean.py                     parse, filter, pandera-validate, quarantine
    aggregate.py                 silver -> star schema + generation-weighted mart
  schemas.py                  pandera data contracts enforced at bronze->silver
  warehouse/
    duckdb_loader.py             idempotent upsert loader (DuckDB, dev/CI)
    ddl_postgres.sql             production schema (Postgres) — see Roadmap
  quality/
    checks.py                    11 post-load data-quality checks
    report.py                    runs the checks, persists logs/dq/<run_id>.json
  orchestration/
    pipeline.py                   task/Flow primitives (retries, timing, RunRecord)
    flow.py                       the actual pipeline DAG
  serving/
    main.py                       FastAPI app: REST API only (no dashboard mount)
  dashboard/
    app.py                        Streamlit reporting dashboard, reads DuckDB directly

data/
  bronze/ silver/ gold/          the medallion layers, one subfolder per source/table
  warehouse.duckdb               the embedded warehouse file

logs/
  runs/<run_id>.json             full detail for one pipeline run
  runs_index.jsonl                rolling index of all runs (newest-appended)
  dq/<run_id>.json, dq/latest.json  data-quality reports

tests/                          16 tests — schemas, aggregation logic, DQ checks, integration
```

## Data sources

| # | Source | What it is | Real or simulated |
|---|---|---|---|
| 1 | `ENERGY_URL` (`config.py`) | Our World in Data's global energy dataset — ~130 metrics per country per year (1900–present): generation mix, consumption, emissions, carbon intensity | **Real**, actively maintained, mirrored on GitHub by the publisher itself |
| 2 | `REGION_URL` (`config.py`) | ISO 3166 country-to-region/sub-region mapping (UN M49 geoscheme) | **Real**, mirrored on GitHub |

Unlike the geospatial sibling project, both sources here are real —
there's no simulated component. The trade-off is the opposite one: this
dataset updates a few times a year, not continuously, so the interesting
engineering problem isn't messiness-at-ingestion but **avoiding redundant
snapshots** of a large, slow-changing file (see
[`ingest_energy_data()`](#srcingestion--bronze-layer-connectors) below).

## Pipeline: bronze → silver → gold

### Bronze — raw landing

- **`ingest_energy_data()`** fetches the ~9 MB OWID CSV, SHA-256-checksums
  it, and compares against the checksum of the most recent bronze
  snapshot. If unchanged, it **does not write a new file** — only a
  sanity-parse still runs (`len(df) >= 1000` and an `iso_code` column
  present), so a corrupt or truncated download still fails the task
  immediately. This keeps `data/bronze/energy/` from filling up with
  hundreds of byte-identical CSVs between the dataset's actual update
  cycles.
- **`ingest_region_mapping()`** fetches the much smaller ISO 3166 CSV the
  same way (checksum + sidecar `*.meta.json` + sanity-parse checking for
  an `alpha-3` column) but always lands a fresh snapshot — the mapping is
  small enough, and changes rarely enough, that the unchanged-skip
  optimization isn't worth the extra state.

Every connector writes a sidecar `*.meta.json` (source URL, ingestion
timestamp, SHA-256 checksum, size) alongside the raw file, so every
downstream row can be traced back to exactly which raw file produced it.

### Silver — validated & conformed

`src/transform/clean.py` parses each bronze source and validates it
against the `pandera` schemas in `src/schemas.py`:

- **`clean_energy()`** — keeps only rows with a real `iso_code` (the OWID
  source also publishes continent/bloc aggregates like `"Europe"` or
  `"World"` with no ISO code — a legitimate part of the *source*, but out
  of scope for a star schema modelling country-year grain) and only years
  `>= MIN_YEAR` (1990 — earlier coverage is too sparse across countries to
  be useful). Selects the `FACT_METRICS` subset from `config.py`,
  validates against `energy_fact_schema`, quarantines failures.
- **`clean_regions()`** — renames the source's `alpha-3`/`sub-region`
  columns, drops rows with no ISO code, de-duplicates on `iso_code`,
  validates against `country_schema`, quarantines failures.

`country_schema` requires a 3-letter uppercase `iso_code` and a non-empty
`country` name; `region`/`sub_region` are nullable. `energy_fact_schema`
requires `iso_code` + `year` (1990–2030) and treats every metric column as
**nullable with a range check applied only when present** — OWID's own
data is genuinely sparse for many country-years (a small island nation in
1994 may have no `solar_share_elec` figure at all), so dropping incomplete
rows would silently bias the dataset toward larger, better-instrumented
economies. Share columns (`*_share_elec`) are checked against `[0, 110]`,
not `[0, 100]` — a handful of source rows exceed 100 by rounding/definition
quirks (e.g. net-exporter double counting), and the schema documents that
rather than silently truncating it away.

Rows that fail validation are **quarantined**, not silently dropped or
silently let through: they're written to
`data/silver/<source>/quarantine.json` alongside the clean output, and the
task's summary reports how many rows went in, out, and to quarantine.

### Gold — star schema

`src/transform/aggregate.py` builds four tables from the silver parquet
files (see [Data model](#data-model-star-schema) below for full column
lists):

1. **`dim_country`** — one row per ISO code, using the most recent
   non-null country name across the whole time series (in case the source
   renamed anything — rare, but real for some small entities), left-joined
   to `region`/`sub_region` from the ISO mapping.
2. **`dim_year`** — one row per year present in the energy fact data, with
   a derived `decade` and an `is_paris_era` flag (`year >= 2016`, when the
   Paris Agreement entered into force).
3. **`fact_country_year_energy`** — the metric grain: one row per
   country-year, carrying every metric in `config.FACT_METRICS`.
4. **`fact_region_year_summary`** — region × year, **generation-weighted**
   rather than a simple country average (see
   [Design decisions](#design-decisions-worth-knowing-about-and-their-trade-offs)
   for why that distinction is the single most important modelling choice
   in this project).

### Loading into the warehouse

`src/warehouse/duckdb_loader.py` loads gold parquet into DuckDB with an
**idempotent upsert** (`INSERT ... ON CONFLICT (<primary key>) DO UPDATE`),
so re-running the pipeline against unchanged source data doesn't duplicate
rows — a run's `load_gold` task can be safely retried or repeated. Every
upsert also appends a row to `load_log` (table, row count, run ID,
timestamp) for traceability independent of the JSON run records.

`DUCKDB_PATH` / `POSTGRES_DSN` in `config.py` decide which backend runs;
`src/warehouse/ddl_postgres.sql` is the equivalent production schema with
foreign keys and indexes — see
[Roadmap](#roadmap-honest-next-steps-not-implemented) for why the Postgres
loader itself isn't implemented yet.

## Data model (star schema)

```mermaid
erDiagram
    dim_country ||--o{ fact_country_year_energy : "iso_code"
    dim_year ||--o{ fact_country_year_energy : "year"
    dim_year ||--o{ fact_region_year_summary : "year"

    dim_country {
        varchar iso_code PK
        varchar country
        varchar region
        varchar sub_region
        timestamp loaded_at
    }
    dim_year {
        int year PK
        int decade
        boolean is_paris_era
        timestamp loaded_at
    }
    fact_country_year_energy {
        varchar iso_code PK_FK
        int year PK_FK
        double population
        double gdp
        double electricity_generation
        double electricity_demand
        double fossil_share_elec
        double renewables_share_elec
        double nuclear_share_elec
        double low_carbon_share_elec
        double greenhouse_gas_emissions
        double carbon_intensity_elec
        timestamp loaded_at
    }
    fact_region_year_summary {
        varchar region PK
        int year PK_FK
        int n_countries
        double total_electricity_generation
        double total_population
        double renewables_share_elec
        double fossil_share_elec
        timestamp loaded_at
    }
```

`fact_region_year_summary.region` is a derived string grouping (from
`dim_country.region`), not its own dimension table — there's no
`dim_region`, since region membership never needs its own attributes
beyond the name. Every foreign key shown is always populated by
construction; the ER diagram above shows a representative subset of
columns — the full column lists are below.

**`dim_country`** (220 rows)

| Column | Type | Notes |
|---|---|---|
| `iso_code` | `VARCHAR` PK | 3-letter ISO 3166-1 alpha-3 code |
| `country` | `VARCHAR` | most recent non-null name for that code |
| `region`, `sub_region` | `VARCHAR` | UN geoscheme; `NULL` for ~3 codes with no ISO mapping match |
| `loaded_at` | `TIMESTAMP` | set by the upsert loader |

**`dim_year`** (36 rows, 1990–2025)

| Column | Type | Notes |
|---|---|---|
| `year` | `INTEGER` PK | |
| `decade` | `INTEGER` | `(year // 10) * 10` |
| `is_paris_era` | `BOOLEAN` | `year >= 2016` |
| `loaded_at` | `TIMESTAMP` | |

**`fact_country_year_energy`** (7,696 rows; PK `iso_code, year`)

27 metric columns carried through from the ~130-column source (chosen in
`config.FACT_METRICS` to cover scale, the generation mix as both share and
absolute TWh, and outcome metrics), all `DOUBLE` and nullable except the
keys:

| Group | Columns |
|---|---|
| Scale | `population`, `gdp`, `electricity_generation`, `electricity_demand` |
| Mix — share of generation | `fossil_share_elec`, `renewables_share_elec`, `nuclear_share_elec`, `low_carbon_share_elec`, `coal_share_elec`, `gas_share_elec`, `oil_share_elec`, `hydro_share_elec`, `wind_share_elec`, `solar_share_elec`, `biofuel_share_elec`, `other_renewables_share_elec` |
| Mix — absolute TWh | `coal_electricity`, `gas_electricity`, `oil_electricity`, `nuclear_electricity`, `hydro_electricity`, `wind_electricity`, `solar_electricity` |
| Outcome | `greenhouse_gas_emissions`, `carbon_intensity_elec`, `energy_per_capita`, `per_capita_electricity` |

**`fact_region_year_summary`** (180 rows = 5 regions × 36 years; PK
`region, year`)

| Column | Type | Notes |
|---|---|---|
| `region`, `year` | PK | |
| `n_countries` | `INTEGER` | countries contributing to that region-year |
| `total_electricity_generation`, `total_population` | `DOUBLE` | summed, not averaged |
| the 9 `*_share_elec` columns | `DOUBLE` | **generation-weighted** mean, not a simple country average — see `_weighted_mean()` in `src/transform/aggregate.py` |
| `loaded_at` | `TIMESTAMP` | |

## Data quality

Two independent lines of defence:

1. **Schema validation** (`pandera`, at bronze→silver) catches malformed
   *rows* — wrong type, out-of-range value, invalid ISO code — before they
   ever reach silver. See [Silver](#silver--validated--conformed) above.
2. **Warehouse-level checks** (`src/quality/checks.py`, after loading)
   catch things only visible once a table is assembled: referential
   integrity, freshness, duplicate keys, population-level plausibility.

The 11 checks currently run, each an `error` (fails the run) or `warn`
(reported but doesn't fail it) — details below are from an actual run
(`logs/dq/latest.json`):

| Check | Severity | What it verifies | Latest run |
|---|---|---|---|
| `country_count_plausible` | error | 150–260 rows in `dim_country` | 220 countries |
| `dim_country_pk_unique` | error | no duplicate `iso_code` | 0 duplicates |
| `region_mapping_coverage` | warn | < 10% of countries have no region match | 1.4% (3 countries) |
| `fact_rows_present` | error | `fact_country_year_energy` has > 1000 rows | 7,696 rows |
| `fact_energy_pk_unique` | error | no duplicate `(iso_code, year)` | 0 duplicates |
| `fact_energy_referential_integrity` | error | no fact row references an unknown `iso_code` | 0 orphans |
| `share_metrics_within_range` | error | no `renewables_share_elec`/`fossil_share_elec` outside `[0, 110]` | 0 out-of-range |
| `data_recency` | warn | latest year in the warehouse is within 3 years of today | latest year 2025 |
| `renewables_share_completeness` | warn | < 40% of rows missing `renewables_share_elec` | 19.8% missing |
| `region_rollup_present` | warn | `fact_region_year_summary` is non-empty | 180 rows |
| `region_rollup_shares_within_range` | error | no regional share outside `[0, 110]` | 0 out-of-range |

`src/quality/report.py` runs all checks, summarizes them (`status` is
`fail` if any error failed, else `warn` if any warning failed, else
`pass`), and persists the result to `logs/dq/<run_id>.json` and
`logs/dq/latest.json` — the latter is what `/api/data-quality` and the
dashboard's sidebar badge read. CI (`.github/workflows/ci.yml`) fails the
build if `status` comes back `fail`.

## Orchestration & observability

`src/orchestration/pipeline.py` is the same small, dependency-free
`task`/`Flow` pair used by the geospatial sibling project — enough
structure to show retries, structured logging, and persisted run
metadata, without a scheduler server for a project this size. The
vocabulary intentionally mirrors Prefect/Dagster.

- **`task(name, retries=2, retry_delay_s=2.0)`** wraps a plain function
  with retry-with-backoff and timing. A wrapped function may return a
  plain value, or `(value, summary_dict)` if it wants specific numbers
  (row counts, bytes, etc.) surfaced in the run record.
- **`Flow`** runs a sequence of tasks (`flow.run_task(...)`), fails fast on
  the first failed task, and on `finish()` persists a `RunRecord` to
  `logs/runs/<run_id>.json` — plus a one-line summary appended to
  `logs/runs_index.jsonl` for fast "list recent runs" queries.

`src/orchestration/flow.py` defines the actual 10-task DAG:
`ingest_energy_data, ingest_region_mapping → clean_energy, clean_regions →
build_dim_country, build_dim_year, build_fact_country_year_energy,
build_fact_region_year_summary → load_gold → run_quality_report`.

A real run record looks like this (trimmed to two tasks;
`logs/runs/89eae5c43f1d.json` has the full ten):

```json
{
  "run_id": "89eae5c43f1d",
  "flow_name": "energy_platform_refresh",
  "started_at": "2026-07-25T19:33:13.037907+00:00",
  "finished_at": "2026-07-25T19:33:16.301299+00:00",
  "status": "success",
  "tasks": [
    {
      "name": "ingest_energy_data",
      "status": "success",
      "attempts": 1,
      "duration_s": 1.33,
      "output_summary": {"rows": 23377, "bytes": 9229369, "new_snapshot": true},
      "error": null
    },
    {
      "name": "build_fact_region_year_summary",
      "status": "success",
      "attempts": 1,
      "duration_s": 0.97,
      "output_summary": {"rows": 180, "regions": 5},
      "error": null
    }
  ]
}
```

`/api/runs` and `/api/runs/{run_id}` serve this.

## Serving API

`src/serving/main.py` — FastAPI, read-only, CORS-open, **API only** (no
dashboard mounted here — that's the Streamlit process below). Run it and
open **http://localhost:8000/docs** for live interactive docs. A single
persistent read-only DuckDB connection is opened at startup rather than
reconnecting per request — see
[Design decisions](#design-decisions-worth-knowing-about-and-their-trade-offs)
for the bug that motivated this.

| Endpoint | What it returns |
|---|---|
| `GET /api/countries` | `dim_country`, alphabetical |
| `GET /api/countries/{iso_code}/timeseries` | the full 1990–present time series for one country |
| `GET /api/regions?year=` | `fact_region_year_summary`, optionally filtered to one year |
| `GET /api/rankings?metric=&year=&n=&ascending=&min_generation_twh=` | top/bottom N countries by any metric in `FACT_METRICS`, excluding grids below `min_generation_twh` so tiny countries don't dominate the ranking |
| `GET /api/summary` | headline global figures: country count, year range, latest-year total generation/population, latest-year **generation-weighted** global renewables share |
| `GET /api/runs?limit=` | pipeline run history, newest first |
| `GET /api/runs/{run_id}` | full detail for one run (per-task timing, errors) |
| `GET /api/data-quality` | latest data-quality report |
| `GET /api/health` | liveness check |

## Dashboard

`streamlit run src/dashboard/app.py` → **http://localhost:8501**. Reads
DuckDB **directly**, not through the API — the standard pattern for an
internal BI tool: lower latency, and no dependency on the API process
being up. `@st.cache_data(ttl=300)` caches query results for 5 minutes so
repeated widget interactions don't hammer the file.

- **Sidebar** — a year slider (1990 to the latest loaded year), a metric
  selector (11 curated metrics with human-readable labels), a
  multi-region filter, and a **pipeline-health badge** (🟢/🟡/🔴) reading
  the same `logs/dq/latest.json` the API serves — so a broken upstream
  pipeline is visible to a report viewer, not just to someone checking
  logs.
- **KPI row** — global generation-weighted renewables share (with a
  year-over-year delta), total electricity generated, population covered,
  countries tracked.
- **World choropleth** of the selected metric for the selected year
  (`plotly.express.choropleth`), colour scale flipped automatically for
  "more is better" metrics (renewables/low-carbon/wind/solar/hydro) versus
  "more is worse" ones.
- **Top-15 leaderboard** for the selected metric, excluding sub-1 TWh
  grids so the ranking isn't dominated by statistical noise from tiny
  countries — the same `min_generation_twh` guard the API's `/api/rankings`
  exposes.
- **Regional generation-mix comparison** — a stacked bar of the nine
  `*_share_elec` mix columns per region, generation-weighted as described
  above.
- **Country deep-dive** — a full generation-mix history as a stacked area
  chart for any of the 220 countries (defaults to Germany), plus headline
  KPIs for its latest year.

## Configuration

Everything that varies between a laptop run and a scheduled/production
run is read from environment variables in `config.py`, with local
defaults:

| Variable | Default | Purpose |
|---|---|---|
| `DATA_DIR` | `./data` | root of bronze/silver/gold |
| `LOG_DIR` | `./logs` | run + data-quality logs |
| `DUCKDB_PATH` | `./data/warehouse.duckdb` | embedded warehouse file |
| `POSTGRES_DSN` | unset | e.g. `postgresql://user:pass@host:5432/energyplatform` (loader not yet implemented — see Roadmap) |
| `PORT` | `8000` (api) / `8501` (dashboard) | used by each Dockerfile's entrypoint command |

`ENERGY_URL`, `REGION_URL`, `FACT_METRICS`, and `MIN_YEAR` are constants
in `config.py`, not env-configurable, since they identify specific
published datasets and a modelling choice rather than a
deployment-specific setting.

## Running it locally

```bash
pip install -r requirements.txt

python scripts/run_pipeline.py     # first run builds the warehouse from scratch

uvicorn src.serving.main:app --reload --port 8000     # API
streamlit run src/dashboard/app.py                     # dashboard
```

Or with `make`:

| Target | Runs |
|---|---|
| `make install` | `pip install -r requirements.txt` |
| `make run` | `python scripts/run_pipeline.py` |
| `make test` | `python -m pytest tests/ -v` |
| `make api` | `uvicorn src.serving.main:app --reload --port 8000` |
| `make dashboard` | `streamlit run src/dashboard/app.py` |
| `make clean` | wipes `data/` and `logs/` back to empty |

Then open **http://localhost:8000/docs** for interactive API docs, or
**http://localhost:8501** for the dashboard.

## Tests & CI

```bash
python -m pytest tests/ -v
```

16 tests across four files:

| File | Covers |
|---|---|
| `test_schemas.py` | pandera schema contracts (valid rows, bad ISO codes, out-of-range shares, out-of-scope years) |
| `test_aggregate.py` | `_weighted_mean()` correctness — including the property the README's design rationale depends on: weighted and simple means must actually *diverge* on lopsided data, not just "the function runs" |
| `test_quality.py` | data-quality rule correctness against seeded good/bad warehouse data (country counts, orphan rows, stale data) |
| `test_pipeline_integration.py` | one real end-to-end run against the live OWID/GitHub sources into an isolated temp directory (skips automatically if offline) |

`.github/workflows/ci.yml` runs the test suite on every push/PR to `main`,
then runs the full pipeline and fails the build if the resulting
data-quality report comes back `fail`.

## Docker & deployment

Two separate Dockerfiles, since the API and the dashboard are two
different long-running processes:

- **`Dockerfile`** — `python:3.11-slim`, installs `requirements.txt`,
  runs `uvicorn src.serving.main:app` bound to `$PORT` (default 8000).
- **`Dockerfile.dashboard`** — same base image, runs
  `streamlit run src/dashboard/app.py` bound to `$PORT` (default 8501).

`docker-compose.yml` runs, against a shared DuckDB volume:

- **`api`** — the FastAPI app on port 8000.
- **`dashboard`** — the Streamlit app on port 8501, reading the same
  mounted `data/` volume directly.
- **`scheduler`** — the `Dockerfile` image, looping
  `run_pipeline.py` every 6 hours (`sleep 21600`), sharing the same
  volumes as the other two — the only writer among the three services.
- **`postgres`** *(profile `postgres`, opt-in via
  `docker compose --profile postgres up`)* — a Postgres container with
  `src/warehouse/ddl_postgres.sql` applied as its init schema. Schema
  only — see Roadmap for the loader.

```bash
docker compose up --build              # api + dashboard + scheduler, DuckDB
docker compose --profile postgres up   # + Postgres (schema only)
```

## Module reference

Every module the platform is built from, what it's responsible for, and
its public functions/classes. Read top-to-bottom and it's roughly the
order data moves through the system; `__init__.py` files are empty
package markers throughout and aren't listed individually.

```mermaid
graph LR
    config["config.py"]
    schemas["src/schemas.py"]
    ingestion["src/ingestion/<br/>energy_data · country_mapping"]
    clean["src/transform/clean.py"]
    aggregate["src/transform/aggregate.py"]
    warehouse["src/warehouse/duckdb_loader.py"]
    qchecks["src/quality/checks.py"]
    qreport["src/quality/report.py"]
    orchpipe["src/orchestration/pipeline.py"]
    orchflow["src/orchestration/flow.py"]
    serving["src/serving/main.py"]
    dashboard["src/dashboard/app.py"]
    script["scripts/run_pipeline.py"]

    ingestion --> config
    clean --> schemas
    clean --> config
    aggregate --> config
    warehouse --> config
    qchecks --> warehouse
    qreport --> qchecks
    qreport --> warehouse
    orchflow --> orchpipe
    orchflow --> ingestion
    orchflow --> clean
    orchflow --> aggregate
    orchflow --> warehouse
    orchflow --> qreport
    script --> orchflow
    serving --> warehouse
    serving --> config
    dashboard --> config
```

### `config.py`

The single source of truth for anything that differs between a laptop run
and a scheduled/production run. No functions — just module-level
constants read from environment variables at import time: `ROOT`,
`DATA_DIR`/`BRONZE_DIR`/`SILVER_DIR`/`GOLD_DIR`/`LOG_DIR` (all
auto-created on import), `DUCKDB_PATH`, `POSTGRES_DSN`, the two real
source URLs `ENERGY_URL`/`REGION_URL`, the 27-item `FACT_METRICS` list
carried into the gold fact table, and `MIN_YEAR` (1990). Every other
module imports this one; it imports nothing project-local.

### `src/schemas.py`

The pandera data contracts enforced at the bronze→silver boundary (see
[Silver](#silver--validated--conformed)). Exposes two
`pandera.DataFrameSchema` objects — `country_schema` (3-letter uppercase
`iso_code`, unique, non-empty `country`, nullable `region`/`sub_region`)
and `energy_fact_schema` (`iso_code` + `year` in `[1990, 2030]`, every
metric column nullable with a `[0, 110]` share check or a non-negativity
check applied only when a value is present). Pure declarations, no
functions.

### `src/ingestion/` — bronze-layer connectors

- **`energy_data.py`**
  - `_fetch(url, timeout=120) -> bytes` — thin `urllib` GET, private.
  - `_latest_checksum(out_dir) -> str | None` — reads the checksum out of
    the most recent `*.meta.json`, private; the basis for the
    unchanged-skip optimization.
  - `ingest_energy_data() -> tuple[Path, dict]` — downloads `ENERGY_URL`,
    checksums it, compares against `_latest_checksum`; writes a new
    `data/bronze/energy/*.csv` + `*.meta.json` pair only if the content
    changed, sanity-parses with `pandas` regardless (raises if fewer than
    1000 rows or no `iso_code` column), and returns the *latest* raw path
    (new or previous) plus a `{rows, bytes, raw_path, new_snapshot}`
    summary.
- **`country_mapping.py`**
  - `_fetch(url, timeout=60) -> bytes` — same pattern, private.
  - `ingest_region_mapping() -> tuple[Path, dict]` — downloads
    `REGION_URL`, checksums, always writes a fresh
    `data/bronze/regions/*.csv` + meta pair (no unchanged-skip — this
    source is small and changes rarely enough that the extra state isn't
    worth it), sanity-parses with `pandas` (raises if empty or no
    `alpha-3` column), returns path + summary.

### `src/transform/` — bronze → silver → gold

- **`clean.py`** (bronze → silver: parse, filter, validate, quarantine)
  - `_latest(glob_pattern, directory) -> Path` — finds the most recently
    written bronze file matching a pattern, private helper shared by both
    functions below.
  - `clean_regions() -> tuple[Path, dict]` — reads the latest bronze
    regions CSV, renames `alpha-3`→`iso_code`/`sub-region`→`sub_region`,
    drops rows with no ISO code, de-duplicates on `iso_code`, validates
    against `schemas.country_schema`, quarantines failures, writes
    `data/silver/regions/regions.parquet`.
  - `clean_energy() -> tuple[Path, dict]` — reads the latest bronze energy
    CSV, keeps only rows with a non-null `iso_code` and `year >=
    config.MIN_YEAR`, selects `["iso_code", "country", "year"] +
    config.FACT_METRICS`, validates the metric columns against
    `schemas.energy_fact_schema`, quarantines failures, re-attaches the
    `country` name column (descriptive, not part of the validated schema),
    writes `data/silver/energy/energy.parquet`.
  - Both functions follow the same quarantine pattern: rows that fail
    `pandera` validation go to `data/silver/<source>/quarantine.json`
    instead of being dropped or passed through silently.
- **`aggregate.py`** (silver → gold: the star schema + weighted mart)
  - `SHARE_METRICS` — module-level list of every `*_share_elec` column in
    `config.FACT_METRICS`, used by the regional rollup below.
  - `build_dim_country() -> tuple[Path, dict]` — takes the most recent
    non-null country name per `iso_code` across the whole time series
    (handles rare mid-series renames), left-joins region/sub_region from
    silver regions, writes `data/gold/dim_country.parquet`; summary
    reports how many rows got no region match.
  - `build_dim_year() -> tuple[Path, dict]` — one row per distinct year in
    silver energy, with derived `decade` and `is_paris_era` (`year >=
    2016`), writes `data/gold/dim_year.parquet`.
  - `build_fact_country_year_energy() -> tuple[Path, dict]` — silver
    energy projected to `["iso_code", "year"] + config.FACT_METRICS`,
    writes `data/gold/fact_country_year_energy.parquet`.
  - `_weighted_mean(values, weights) -> float` — private: masks out rows
    where either the value or the weight is null or the weight is `<= 0`,
    then returns `np.average` over what's left; returns `NaN` if nothing
    survives the mask. This is the function
    [`test_aggregate.py`](#tests--ci) checks actually diverges from a
    simple mean on lopsided data.
  - `build_fact_region_year_summary() -> tuple[Path, dict]` — joins the
    country-year fact to `dim_country.region`, drops rows with no region,
    groups by `(region, year)`, sums `electricity_generation`/`population`,
    and computes every `SHARE_METRICS` column as a **generation-weighted**
    mean via `_weighted_mean(share, electricity_generation)` — see
    [Design decisions](#design-decisions-worth-knowing-about-and-their-trade-offs)
    for why. Writes `data/gold/fact_region_year_summary.parquet`.

### `src/warehouse/`

- **`duckdb_loader.py`** — the implemented loader (embedded DuckDB, used
  in dev/CI/local):
  - `DDL` — the `CREATE TABLE IF NOT EXISTS` statements for all four
    warehouse tables (two dims, two facts) plus `load_log`.
  - `UPSERT_COLUMNS`, `PRIMARY_KEYS` — dicts that drive a *generic*
    upsert statement per table, so adding a metric column only means
    editing these two dicts, the corresponding `_*_METRIC_COLS` list, and
    the DDL.
  - `get_connection(read_only=False) -> duckdb.DuckDBPyConnection` — opens
    (or creates) the DuckDB file at `config.DUCKDB_PATH`; applies `DDL`
    only on a read-write connection (the API opens a read-only one at
    startup and never runs `DDL` against it).
  - `upsert_table(con, table, parquet_path, run_id) -> int` — a generic
    `INSERT ... SELECT ... FROM read_parquet(...) ON CONFLICT (<pk>) DO
    UPDATE` — the idempotency mechanism described in
    [Loading into the warehouse](#loading-into-the-warehouse) — and logs
    the row count to `load_log`.
  - `load_gold(run_id="manual") -> tuple[None, dict]` — calls
    `upsert_table` for all four gold parquet files if present, returns
    `{table_name: row_count}`.
- **`ddl_postgres.sql`** — *not Python* — the equivalent production
  schema for Postgres 14+: foreign keys from both fact tables to their
  dimensions, `CHECK` constraints on the share columns, and indexes on
  `fact_country_year_energy(year)` / `(iso_code)`. Applied manually
  (`psql $POSTGRES_DSN -f src/warehouse/ddl_postgres.sql`); no Python
  loader targets it yet — see
  [Roadmap](#roadmap-honest-next-steps-not-implemented).

### `src/quality/`

- **`checks.py`**
  - `CheckResult` — a small `dataclass` (`name`, `passed`, `detail`,
    `severity`).
  - `_check(name, passed, detail, severity="error") -> CheckResult` —
    constructor helper, private.
  - `run_all_checks(con) -> list[CheckResult]` — runs the 11 checks listed
    in [Data quality](#data-quality) against an open warehouse connection
    and returns every result (not just failures).
  - `summarize(results) -> dict` — reduces the list to the report shape
    served by the API: counts, overall `status`
    (`fail`/`warn`/`pass`), and the full per-check list.
- **`report.py`**
  - `run_quality_report(run_id="manual") -> tuple[Path, dict]` — opens a
    connection, calls `run_all_checks` + `summarize`, writes the result
    to both `logs/dq/<run_id>.json` (this run, for history) and
    `logs/dq/latest.json` (overwritten every run, what `/api/data-quality`
    and the dashboard's sidebar badge actually read), returns a condensed
    `{status, failed_errors, failed_warnings}` summary for the run record.

### `src/orchestration/`

- **`pipeline.py`** — the generic `task`/`Flow` primitives, no knowledge
  of this project's specific pipeline (identical in shape to the
  geospatial sibling project's copy):
  - `TaskResult` — `dataclass` (`name`, `status`, `attempts`,
    `duration_s`, `output_summary`, `error`).
  - `RunRecord` — `dataclass` (`run_id`, `flow_name`, `started_at`,
    `finished_at`, `status`, `tasks`) with a `to_dict()` for
    JSON-serializing.
  - `task(name=None, retries=2, retry_delay_s=2.0)` — a decorator
    factory; the wrapped function gets retry-with-fixed-delay, timing,
    and structured logging for free, and always returns
    `(value, TaskResult)` regardless of what the wrapped function returns.
  - `Flow` — `__init__(name)` mints a `run_id` (`uuid4().hex[:12]`);
    `run_task(task_callable, *args, **kwargs)` executes a decorated task,
    appends its `TaskResult`, and fails the whole flow fast on the first
    task failure; `finish()` finalizes status + timestamp and calls
    `_persist()`; `_persist()` writes `logs/runs/<run_id>.json` and
    appends a one-line summary to `logs/runs_index.jsonl`.
- **`flow.py`** — the actual DAG for *this* platform:
  - Wraps every ingestion/clean/aggregate/load/quality function from the
    modules above with `task(...)`, giving each a stable name
    (`t_ingest_energy`, `t_clean_regions`, `t_build_fact_region_year_summary`,
    etc.); `t_load_gold` and `t_run_quality_report` use `retries=1`/`0`
    respectively since retrying a load or a read-only report rarely helps.
  - `run_pipeline() -> dict` — builds a `Flow` named
    `"energy_platform_refresh"`, runs all 10 tasks in dependency order
    (ingest → clean → aggregate → load → quality), returns
    `flow.finish().to_dict()`.
  - `if __name__ == "__main__":` — lets the module be run directly
    (`python -m src.orchestration.flow`), not just via
    `scripts/run_pipeline.py`.

### `src/serving/`

- **`main.py`** — the FastAPI application described in full in
  [Serving API](#serving-api): builds the `app` with a `lifespan` context
  manager that opens the single persistent read-only connection at
  startup and closes it at shutdown, adds open CORS middleware, defines
  `_query()`/`_query_one()` (thread-lock-guarded query helpers used by
  every route, both raising `503` if the warehouse doesn't exist yet), and
  the 9 `/api/*` route handlers. No static-file mount and no `/` route —
  unlike the geospatial sibling project, the dashboard here is a fully
  separate process, not files served by this app.

### `src/dashboard/`

- **`app.py`** — the Streamlit reporting dashboard described in full in
  [Dashboard](#dashboard): `get_con()` (cached DuckDB read-only connection,
  `st.stop()`s with a helpful message if the warehouse doesn't exist yet),
  `q()` (a `@st.cache_data(ttl=300)`-wrapped query helper), the sidebar
  (year slider, metric selector, region multiselect, pipeline-health
  badge reading `logs/dq/latest.json`), the KPI row (generation-weighted
  global renewables share with a year-over-year delta), the world
  choropleth (`plotly.express.choropleth`, colour scale direction chosen
  per metric), the top-15 leaderboard bar chart, the regional stacked-bar
  generation mix, and the country deep-dive (stacked-area mix history +
  latest-year KPIs, defaulting to Germany if present). `METRIC_LABELS` and
  `MIX_COLUMNS` are the module-level lookup tables driving labels and
  consistent colours across all four charts.

### `scripts/run_pipeline.py`

The CLI entry point and cron/scheduler target. `main()`: calls
`orchestration.flow.run_pipeline()`, prints a per-task OK/FAIL line with
duration and summary/error, exits with status `1` if the run failed (so a
cron wrapper or CI step can detect it).

### `tests/`

See [Tests & CI](#tests--ci) for the full table; briefly, one file per
concern: `test_schemas.py` (pandera contracts), `test_aggregate.py`
(weighted-mean correctness, including that it actually diverges from a
simple mean), `test_quality.py` (DQ rule correctness against seeded data),
`test_pipeline_integration.py` (one real end-to-end run, network-gated).

## Design decisions worth knowing about (and their trade-offs)

- **Two consumers, one warehouse.** The dashboard queries DuckDB directly
  (lower latency, no dependency on the API being up — the standard pattern
  for an internal BI tool); the API is the integration point for other
  services. Both are read-only against the same file; the pipeline/
  scheduler is the only writer. This is the one structural place this
  project diverges from the geospatial sibling project, which mounts its
  dashboard as static files on the API itself.
- **A real bug, caught and fixed properly, not papered over.** Reconnecting
  to DuckDB per API request caused an intermittent segfault under load
  (verified with a stress test — this wasn't a one-off flake). Fixed by
  switching to a single persistent **read-only** connection opened at
  startup, with a lock around query execution since FastAPI can run sync
  endpoints across worker threads. This is also just better practice
  regardless of the bug — cheaper than reconnecting every request, and it
  means the scheduler's write connection and the API's read connection
  never fight over the file lock.
- **Generation-weighted regional rollups, not simple country averages.**
  A plain mean of `renewables_share_elec` across Europe would let Iceland
  (tiny grid, ~100% renewable) move the number exactly as much as Germany
  (huge grid). `fact_region_year_summary` weights by each country's
  `electricity_generation` instead — see `_weighted_mean()` in
  `src/transform/aggregate.py` and the tests in `tests/test_aggregate.py`,
  which assert the weighted and simple means actually diverge, not just
  that the function runs.
- **Nullable metrics are a modelling choice, not a shortcut.** OWID's own
  data is genuinely sparse for many country-years (a small island nation
  in 1994 may have no `solar_share_elec` figure at all). The schema makes
  every metric except the keys nullable, and enforces range checks only
  when a value is present — dropping those rows would silently bias the
  dataset toward larger, better-instrumented economies. Consistent with
  that, the dashboard's `renewables_share_completeness` check is a `warn`,
  not an `error`: missing data here is expected, not a defect.
  Share columns are checked against `[0, 110]`, not `[0, 100]`, since a
  handful of source rows legitimately exceed 100 by rounding/definition
  quirks — documented rather than silently truncated.
- **Checksum-gated bronze snapshots for the large, slow-moving source.**
  The OWID dataset updates a few times a year, not continuously. Bronze
  only writes a new snapshot file if the content actually changed since
  the last run (`ingest_energy_data()` hashes the response first) —
  otherwise every run would fill bronze with hundreds of byte-identical
  9 MB CSVs. The small ISO-mapping source skips this optimization
  deliberately: it's cheap enough, and changes rarely enough, that the
  extra state isn't worth carrying.
- **DuckDB for dev/CI, Postgres DDL for production, honestly scoped.**
  Same trade-off as the geospatial sibling project: DuckDB needs no
  server, which keeps `make test` and CI fast, and its SQL is close enough
  to Postgres that the transition is mostly a new loader module, not a
  redesign. `src/warehouse/ddl_postgres.sql` defines the production schema
  (foreign keys, `CHECK` constraints, indexes) — **note: the Postgres
  loader itself isn't implemented yet**, only the schema and the
  docker-compose scaffold. See Roadmap.
- **A hand-rolled `task`/`Flow` orchestrator instead of Airflow/Prefect.**
  Enough structure to show retries, structured logging, and persisted run
  metadata, without a scheduler server for a project this size. The
  vocabulary intentionally mirrors Prefect/Dagster's; swapping in either is
  a matter of decorating the same functions differently, not a rewrite.

## Roadmap (honest next steps, not implemented)

- `src/warehouse/postgres_loader.py` — same `upsert_table()`/`load_gold()`
  interface as the DuckDB loader, targeting `POSTGRES_DSN`, so `config.py`
  is already the single place that decides which backend runs.
- A second, faster-moving source (e.g. daily wholesale electricity prices)
  to make the "when did this last change" story more interesting than an
  annual/biannual statistical release.
- Authentication on the API (currently open, matching the geospatial
  sibling project's scope — fine for a portfolio demo, not for
  production).

---

<a id="deutsch"></a>
# Global Energy Transition Data Platform (Deutsch)

*[English version further above ↑](#global-energy-transition-data-platform)*

Eine End-to-End-Data-Engineering-Pipeline samt Data Warehouse: zwei reale,
unabhängig voneinander veröffentlichte Quellen (ein globaler
Energie-Datensatz mit ~130 Metriken und eine ISO-Länder-Region-Zuordnung)
landen zunächst als Rohdateien, werden validiert und bereinigt, verknüpft
und zu einem Star-Schema aggregiert, und schließlich in ein abfragbares
Data Warehouse geladen — zugänglich über **zwei unabhängige Konsumenten**:
eine REST-API (FastAPI) für programmatischen Zugriff und ein
Streamlit-Dashboard für menschliches Reporting, mit
Datenqualitätsprüfungen und Lauf-Observability auf jeder Stufe.

Domäne: der globale Strommix (Kohle, Gas, Öl, Kernkraft, Wasserkraft,
Wind, Solar, Bioenergie) und Emissionen, für 220 Länder, von 1990 bis
heute. Der Fokus liegt auf **Data Engineering**, nicht auf Analyse: im
Vordergrund stehen Ingestion, Validierung, idempotentes Laden,
Orchestrierung, Tests und Observability — das Dashboard macht diese
Arbeit sichtbar, ist aber nicht der eigentliche Zweck des Projekts. Es ist
das Schwesterprojekt der Berlin-Geodatenplattform, nutzt dieselbe
Medaillon-Architektur und dieselben Orchestrierungs-Bausteine, jedoch für
eine ganz andere Domäne und Datenform (keine Geometrie, keine simulierte
Quelle, zwei Serving-Layer statt einem).

## Inhalt

- [Architektur](#architektur)
- [Projektstruktur](#projektstruktur)
- [Datenquellen](#datenquellen)
- [Pipeline: Bronze → Silver → Gold](#pipeline-bronze--silver--gold-1)
- [Datenmodell (Star-Schema)](#datenmodell-star-schema)
- [Datenqualität](#datenqualität)
- [Orchestrierung & Observability](#orchestrierung--observability)
- [Serving-API](#serving-api-1)
- [Dashboard](#dashboard-1)
- [Konfiguration](#konfiguration)
- [Lokale Ausführung](#lokale-ausführung)
- [Tests & CI](#tests--ci-1)
- [Docker & Deployment](#docker--deployment-1)
- [Modulreferenz](#modulreferenz)
- [Wichtige Designentscheidungen](#wichtige-designentscheidungen-und-ihre-kompromisse)
- [Roadmap](#roadmap-ehrliche-nächste-schritte-nicht-umgesetzt)

## Architektur

```mermaid
flowchart LR
    subgraph Sources
        A1[OWID-Energiedatensatz<br/>~130 Metriken · 220 Länder · 1990-2025 · GitHub]
        A2[ISO-3166-Regionszuordnung<br/>UN-Geoschema · GitHub]
    end

    subgraph Bronze [Bronze — Rohdaten-Landung]
        B1[(csv + Checksumme<br/>Snapshot übersprungen, falls unverändert)]
        B2[(csv + Checksumme)]
    end

    subgraph Silver [Silver — validiert & vereinheitlicht]
        C1[energy.parquet<br/>nur Länderzeilen, ab 1990]
        C2[regions.parquet]
    end

    subgraph Gold [Gold — Star-Schema + Mart]
        D1[dim_country]
        D2[dim_year]
        D3[fact_country_year_energy]
        D4[fact_region_year_summary<br/>erzeugungsgewichtet]
    end

    E[(Warehouse<br/>DuckDB / Postgres)]
    F[FastAPI<br/>REST-API]
    G[Streamlit<br/>Reporting-Dashboard]
    H[Datenqualitätsprüfungen +<br/>Lauf-Observability]

    A1 --> B1 --> C1 --> D1 & D3
    A2 --> B2 --> C2 --> D1
    D3 --> D4
    D1 & D2 & D3 & D4 --> E
    E --> F
    E --> G
    E --> H --> F
    H --> G
```

Jeder Pfeil ab Bronze ist ein `task` (Retries + strukturiertes Logging +
Zeitmessung) innerhalb eines `Flow` (`src/orchestration/`), der einen
vollständigen Laufdatensatz — Status, Dauer und Zeilen-/Summary-Angaben
jeder Aufgabe — unter `logs/runs/<run_id>.json` persistiert. Genau das
liefert `/api/runs` aus.

### Laufzeit-/Systemsicht

Das Diagramm oben zeigt den *Datenfluss*; dies hier die *Laufzeit* — also
welcher Prozess während des Betriebs mit wem spricht. Drei unabhängige
Prozesse rufen sich nie direkt auf — sie begegnen sich ausschließlich auf
der Festplatte, über die DuckDB-Datei und das `logs/`-Verzeichnis. Das ist
ein Prozess mehr als beim Geodaten-Schwesterprojekt, weil das Dashboard
hier ein zweiter, unabhängiger Lesekonsument ist statt statischer
Dateien, die auf der API gemountet sind:

```mermaid
graph TD
    Browser["Browser<br/>(API-/Docs-Nutzer)"]
    Analyst["Analyst<br/>(Dashboard-Nutzer)"]

    subgraph Proc1 [langlaufender Prozess — uvicorn]
        API["FastAPI-App<br/>src/serving/main.py<br/>eine dauerhafte, nur lesende Verbindung"]
    end

    subgraph Proc2 [langlaufender Prozess — streamlit]
        Dash["Streamlit-App<br/>src/dashboard/app.py<br/>eigene Leseverbindung, 5-Min.-Cache"]
    end

    subgraph Proc3 [geplanter/einmaliger Prozess — Cron oder Schleife]
        Script["scripts/run_pipeline.py"]
        Flow["Flow: 10 Aufgaben<br/>src/orchestration/flow.py"]
    end

    Sources[("OWID- + ISO-3166-Quellen<br/>auf GitHub")]
    Lake[("data/bronze, data/silver, data/gold<br/>(Parquet + Roh-CSV)")]
    DB[("data/warehouse.duckdb<br/>(oder Postgres)")]
    Logs[("logs/runs/*, logs/dq/*")]

    Browser -- "HTTP" --> API
    Analyst -- "HTTP" --> Dash
    API -- "nur lesendes SQL" --> DB
    API -- "liest" --> Logs
    Dash -- "nur lesendes SQL, direkt" --> DB
    Dash -- "liest" --> Logs

    Script --> Flow
    Flow -- "ruft ab" --> Sources
    Flow -- "liest/schreibt Parquet" --> Lake
    Flow -- "Upsert" --> DB
    Flow -- "schreibt" --> Logs
```

Die drei Prozesse teilen sich weder Speicher noch einen direkten
Netzwerkaufruf untereinander — nur die Dateien auf der Festplatte. Das ist
bewusst so gewählt: API und Dashboard bleiben einfach und nur lesend, und
die Pipeline kann neu ausgeführt, wiederholt oder komplett auf einen
anderen Scheduler verlegt werden, ohne einen der beiden Serving-Layer
anzufassen. `docker-compose.yml` bildet das direkt als drei Dienste
(`api`, `dashboard`, `scheduler`) gegen dieselben gemounteten Volumes ab.

## Projektstruktur

```
config.py                     zentrale Konfiguration (Env-Variablen, Pfade, Quell-URLs, Metrikliste)
scripts/run_pipeline.py       CLI-Einstiegspunkt: ingest -> clean -> aggregate -> load -> quality

src/
  ingestion/                  Bronze-Layer-Connectoren (einer pro Quelle)
    energy_data.py               lädt OWIDs globalen Energie-CSV, checksummen-gesteuert
    country_mapping.py           lädt die ISO-3166-Regionszuordnungs-CSV
  transform/                  Bronze -> Silver -> Gold
    clean.py                     parsen, filtern, pandera-validieren, quarantänisieren
    aggregate.py                 Silver -> Star-Schema + erzeugungsgewichteter Mart
  schemas.py                  pandera-Datenverträge an der Grenze Bronze->Silver
  warehouse/
    duckdb_loader.py             idempotenter Upsert-Loader (DuckDB, Dev/CI)
    ddl_postgres.sql             Produktionsschema (Postgres) — siehe Roadmap
  quality/
    checks.py                    11 Datenqualitätsprüfungen nach dem Laden
    report.py                    führt die Prüfungen aus, persistiert logs/dq/<run_id>.json
  orchestration/
    pipeline.py                   task/Flow-Grundbausteine (Retries, Zeitmessung, RunRecord)
    flow.py                       der eigentliche Pipeline-DAG
  serving/
    main.py                       FastAPI-App: nur REST-API (kein Dashboard gemountet)
  dashboard/
    app.py                        Streamlit-Reporting-Dashboard, liest DuckDB direkt

data/
  bronze/ silver/ gold/          die Medaillon-Schichten, ein Unterordner je Quelle/Tabelle
  warehouse.duckdb               die eingebettete Warehouse-Datei

logs/
  runs/<run_id>.json             vollständige Details zu einem Pipeline-Lauf
  runs_index.jsonl                laufender Index aller Läufe (neueste zuletzt angehängt)
  dq/<run_id>.json, dq/latest.json  Datenqualitätsberichte

tests/                          16 Tests — Schemas, Aggregationslogik, DQ-Prüfungen, Integration
```

## Datenquellen

| # | Quelle | Was es ist | Real oder simuliert |
|---|---|---|---|
| 1 | `ENERGY_URL` (`config.py`) | Our World in Datas globaler Energiedatensatz — ~130 Metriken pro Land und Jahr (1900–heute): Strommix, Verbrauch, Emissionen, CO₂-Intensität | **Real**, aktiv gepflegt, vom Herausgeber selbst auf GitHub gespiegelt |
| 2 | `REGION_URL` (`config.py`) | ISO-3166-Zuordnung Land → Region/Subregion (UN-M49-Geoschema) | **Real**, auf GitHub gespiegelt |

Anders als beim Geodaten-Schwesterprojekt sind hier beide Quellen real —
es gibt keine simulierte Komponente. Der Trade-off liegt umgekehrt: Dieser
Datensatz aktualisiert sich einige Male im Jahr, nicht kontinuierlich, das
eigentliche Engineering-Problem ist also nicht "Unordnung beim Ingest",
sondern das **Vermeiden redundanter Snapshots** einer großen, sich selten
ändernden Datei (siehe
[`ingest_energy_data()`](#srcingestion--bronze-layer-connectoren) unten).

## Pipeline: Bronze → Silver → Gold

### Bronze — Rohdaten-Landung

- **`ingest_energy_data()`** lädt die ~9 MB große OWID-CSV, bildet eine
  SHA-256-Checksumme und vergleicht sie mit der Checksumme des zuletzt
  gelandeten Bronze-Snapshots. Ist sie unverändert, wird **keine neue
  Datei geschrieben** — ein Sanity-Parse läuft trotzdem (`len(df) >=
  1000` und eine vorhandene `iso_code`-Spalte), sodass ein
  beschädigter oder abgeschnittener Download sofort laut fehlschlägt.
  Das verhindert, dass `data/bronze/energy/` sich zwischen den echten
  Aktualisierungszyklen des Datensatzes mit hunderten byteidentischen
  CSVs füllt.
- **`ingest_region_mapping()`** lädt die deutlich kleinere ISO-3166-CSV
  auf dieselbe Art (Checksumme + `*.meta.json`-Sidecar +
  Sanity-Parse mit Prüfung auf eine `alpha-3`-Spalte), landet aber immer
  einen frischen Snapshot — die Zuordnung ist klein genug und ändert sich
  selten genug, dass sich die Unverändert-Überspringen-Optimierung nicht
  lohnt.

Jeder Connector schreibt zusätzlich ein `*.meta.json`-Sidecar (Quell-URL,
Ingestion-Zeitstempel, SHA-256-Checksumme, Größe) neben die Rohdatei,
sodass sich jede nachgelagerte Zeile bis zu genau der Rohdatei
zurückverfolgen lässt, die sie erzeugt hat.

### Silver — validiert & vereinheitlicht

`src/transform/clean.py` parst jede Bronze-Quelle und validiert sie gegen
die `pandera`-Schemas in `src/schemas.py`:

- **`clean_energy()`** — behält nur Zeilen mit echtem `iso_code` (die
  OWID-Quelle veröffentlicht auch Kontinent-/Blockaggregate wie
  `"Europe"` oder `"World"` ohne ISO-Code — legitimer Teil der *Quelle*,
  aber außerhalb des Umfangs eines Star-Schemas auf Länder-Jahr-Ebene)
  und nur Jahre `>= MIN_YEAR` (1990 — frühere Abdeckung ist über die
  Länder hinweg zu lückenhaft, um nützlich zu sein). Wählt die
  `FACT_METRICS`-Teilmenge aus `config.py`, validiert gegen
  `energy_fact_schema`, quarantänisiert Fehlschläge.
- **`clean_regions()`** — benennt die Spalten `alpha-3`/`sub-region` der
  Quelle um, verwirft Zeilen ohne ISO-Code, dedupliziert nach
  `iso_code`, validiert gegen `country_schema`, quarantänisiert
  Fehlschläge.

`country_schema` verlangt einen dreistelligen, großgeschriebenen
`iso_code` und einen nicht-leeren `country`-Namen; `region`/`sub_region`
sind nullable. `energy_fact_schema` verlangt `iso_code` + `year`
(1990–2030) und behandelt jede Metrikspalte als **nullable, mit
Bereichsprüfung nur bei vorhandenem Wert** — OWIDs eigene Daten sind für
viele Länder-Jahr-Kombinationen tatsächlich lückenhaft (ein kleiner
Inselstaat mag 1994 schlicht keinen `solar_share_elec`-Wert haben) —
diese Zeilen zu verwerfen würde den Datensatz stillschweigend zugunsten
größerer, besser erfasster Volkswirtschaften verzerren. Anteilsspalten
(`*_share_elec`) werden gegen `[0, 110]` geprüft, nicht `[0, 100]` — eine
Handvoll Quellzeilen überschreitet 100 durch Rundungs-/Definitionseigenheiten
(z. B. doppelte Zählung bei Nettoexporteuren), und das Schema dokumentiert
das, statt es stillschweigend abzuschneiden.

Zeilen, die die Validierung nicht bestehen, werden **quarantänisiert**,
nicht stillschweigend verworfen oder durchgelassen: Sie landen in
`data/silver/<Quelle>/quarantine.json` neben der bereinigten Ausgabe, und
die Zusammenfassung der Aufgabe meldet, wie viele Zeilen hinein-, heraus-
und in die Quarantäne gingen.

### Gold — Star-Schema

`src/transform/aggregate.py` baut vier Tabellen aus den Silver-Parquet-
Dateien (vollständige Spaltenlisten siehe
[Datenmodell](#datenmodell-star-schema) unten):

1. **`dim_country`** — eine Zeile pro ISO-Code, mit dem zuletzt bekannten
   nicht-null Ländernamen über die gesamte Zeitreihe (falls die Quelle
   etwas umbenannt hat — selten, aber bei manchen kleinen Einheiten real),
   left-gejoint mit `region`/`sub_region` aus der ISO-Zuordnung.
2. **`dim_year`** — eine Zeile pro Jahr, das in den Energie-Faktendaten
   vorkommt, mit abgeleitetem `decade` und einem `is_paris_era`-Flag
   (`year >= 2016`, Inkrafttreten des Pariser Abkommens).
3. **`fact_country_year_energy`** — die Metrik-Granularität: eine Zeile
   pro Land-Jahr, mit jeder Metrik aus `config.FACT_METRICS`.
4. **`fact_region_year_summary`** — Region × Jahr, **erzeugungsgewichtet**
   statt einfacher Länderdurchschnitt (siehe
   [Designentscheidungen](#wichtige-designentscheidungen-und-ihre-kompromisse)
   dafür, warum das die wichtigste Modellierungsentscheidung dieses
   Projekts ist).

### Laden ins Warehouse

`src/warehouse/duckdb_loader.py` lädt Gold-Parquet mit einem
**idempotenten Upsert** (`INSERT ... ON CONFLICT (<Primärschlüssel>) DO
UPDATE`) in DuckDB, sodass ein erneuter Pipeline-Lauf gegen unveränderte
Quelldaten keine Zeilen dupliziert — die `load_gold`-Aufgabe eines Laufs
kann gefahrlos wiederholt werden. Jeder Upsert hängt zusätzlich eine Zeile
an `load_log` an (Tabelle, Zeilenanzahl, Run-ID, Zeitstempel) — Rückverfolgbarkeit
unabhängig von den JSON-Laufdatensätzen.

`DUCKDB_PATH` / `POSTGRES_DSN` in `config.py` entscheiden, welches Backend
läuft; `src/warehouse/ddl_postgres.sql` ist das entsprechende
Produktionsschema mit Fremdschlüsseln und Indizes — siehe
[Roadmap](#roadmap-ehrliche-nächste-schritte-nicht-umgesetzt) dafür, warum
der Postgres-Loader selbst noch nicht implementiert ist.

## Datenmodell (Star-Schema)

```mermaid
erDiagram
    dim_country ||--o{ fact_country_year_energy : "iso_code"
    dim_year ||--o{ fact_country_year_energy : "year"
    dim_year ||--o{ fact_region_year_summary : "year"

    dim_country {
        varchar iso_code PK
        varchar country
        varchar region
        varchar sub_region
        timestamp loaded_at
    }
    dim_year {
        int year PK
        int decade
        boolean is_paris_era
        timestamp loaded_at
    }
    fact_country_year_energy {
        varchar iso_code PK_FK
        int year PK_FK
        double population
        double gdp
        double electricity_generation
        double electricity_demand
        double fossil_share_elec
        double renewables_share_elec
        double nuclear_share_elec
        double low_carbon_share_elec
        double greenhouse_gas_emissions
        double carbon_intensity_elec
        timestamp loaded_at
    }
    fact_region_year_summary {
        varchar region PK
        int year PK_FK
        int n_countries
        double total_electricity_generation
        double total_population
        double renewables_share_elec
        double fossil_share_elec
        timestamp loaded_at
    }
```

`fact_region_year_summary.region` ist eine abgeleitete Gruppierungs-
Zeichenkette (aus `dim_country.region`), keine eigene Dimensionstabelle —
es gibt kein `dim_region`, da die Regionszugehörigkeit über den Namen
hinaus keine eigenen Attribute benötigt. Jeder gezeigte Fremdschlüssel ist
konstruktionsbedingt immer befüllt; das ER-Diagramm oben zeigt eine
repräsentative Auswahl der Spalten — die vollständigen Spaltenlisten
folgen unten.

**`dim_country`** (220 Zeilen)

| Spalte | Typ | Anmerkungen |
|---|---|---|
| `iso_code` | `VARCHAR` PK | dreistelliger ISO-3166-1-Alpha-3-Code |
| `country` | `VARCHAR` | zuletzt bekannter nicht-null Name für diesen Code |
| `region`, `sub_region` | `VARCHAR` | UN-Geoschema; `NULL` bei ~3 Codes ohne ISO-Zuordnungstreffer |
| `loaded_at` | `TIMESTAMP` | vom Upsert-Loader gesetzt |

**`dim_year`** (36 Zeilen, 1990–2025)

| Spalte | Typ | Anmerkungen |
|---|---|---|
| `year` | `INTEGER` PK | |
| `decade` | `INTEGER` | `(year // 10) * 10` |
| `is_paris_era` | `BOOLEAN` | `year >= 2016` |
| `loaded_at` | `TIMESTAMP` | |

**`fact_country_year_energy`** (7.696 Zeilen; PK `iso_code, year`)

27 Metrikspalten aus der ~130-spaltigen Quelle übernommen (in
`config.FACT_METRICS` ausgewählt, um Umfang, den Erzeugungsmix als Anteil
und absolute TWh, sowie Ergebnismetriken abzudecken), alle `DOUBLE` und
nullable außer den Schlüsseln:

| Gruppe | Spalten |
|---|---|
| Umfang | `population`, `gdp`, `electricity_generation`, `electricity_demand` |
| Mix — Anteil an der Erzeugung | `fossil_share_elec`, `renewables_share_elec`, `nuclear_share_elec`, `low_carbon_share_elec`, `coal_share_elec`, `gas_share_elec`, `oil_share_elec`, `hydro_share_elec`, `wind_share_elec`, `solar_share_elec`, `biofuel_share_elec`, `other_renewables_share_elec` |
| Mix — absolut in TWh | `coal_electricity`, `gas_electricity`, `oil_electricity`, `nuclear_electricity`, `hydro_electricity`, `wind_electricity`, `solar_electricity` |
| Ergebnis | `greenhouse_gas_emissions`, `carbon_intensity_elec`, `energy_per_capita`, `per_capita_electricity` |

**`fact_region_year_summary`** (180 Zeilen = 5 Regionen × 36 Jahre; PK
`region, year`)

| Spalte | Typ | Anmerkungen |
|---|---|---|
| `region`, `year` | PK | |
| `n_countries` | `INTEGER` | zur Region-Jahr-Kombination beitragende Länder |
| `total_electricity_generation`, `total_population` | `DOUBLE` | summiert, nicht gemittelt |
| die 9 `*_share_elec`-Spalten | `DOUBLE` | **erzeugungsgewichteter** Mittelwert, kein einfacher Länderdurchschnitt — siehe `_weighted_mean()` in `src/transform/aggregate.py` |
| `loaded_at` | `TIMESTAMP` | |

## Datenqualität

Zwei unabhängige Verteidigungslinien:

1. **Schemavalidierung** (`pandera`, an der Grenze Bronze→Silver) fängt
   fehlerhafte *Zeilen* ab — falscher Typ, Wert außerhalb des Bereichs,
   ungültiger ISO-Code — bevor sie Silver überhaupt erreichen. Siehe
   [Silver](#silver--validiert--vereinheitlicht) oben.
2. **Warehouse-Prüfungen** (`src/quality/checks.py`, nach dem Laden)
   fangen Dinge ab, die erst sichtbar werden, wenn eine Tabelle vollständig
   zusammengesetzt ist: referenzielle Integrität, Aktualität, doppelte
   Schlüssel, Plausibilität auf Populationsebene.

Die 11 aktuell laufenden Prüfungen, jeweils `error` (lässt den Lauf
scheitern) oder `warn` (wird gemeldet, lässt den Lauf aber nicht
scheitern) — die Details unten stammen aus einem echten Lauf
(`logs/dq/latest.json`):

| Prüfung | Schweregrad | Was sie prüft | Letzter Lauf |
|---|---|---|---|
| `country_count_plausible` | error | 150–260 Zeilen in `dim_country` | 220 Länder |
| `dim_country_pk_unique` | error | kein doppelter `iso_code` | 0 Duplikate |
| `region_mapping_coverage` | warn | < 10 % der Länder ohne Regionstreffer | 1,4 % (3 Länder) |
| `fact_rows_present` | error | `fact_country_year_energy` hat > 1000 Zeilen | 7.696 Zeilen |
| `fact_energy_pk_unique` | error | kein doppeltes `(iso_code, year)` | 0 Duplikate |
| `fact_energy_referential_integrity` | error | keine Faktenzeile referenziert einen unbekannten `iso_code` | 0 verwaiste Zeilen |
| `share_metrics_within_range` | error | kein `renewables_share_elec`/`fossil_share_elec` außerhalb `[0, 110]` | 0 außerhalb des Bereichs |
| `data_recency` | warn | neuestes Jahr im Warehouse liegt innerhalb von 3 Jahren zu heute | neuestes Jahr 2025 |
| `renewables_share_completeness` | warn | < 40 % der Zeilen ohne `renewables_share_elec` | 19,8 % fehlend |
| `region_rollup_present` | warn | `fact_region_year_summary` ist nicht leer | 180 Zeilen |
| `region_rollup_shares_within_range` | error | kein regionaler Anteil außerhalb `[0, 110]` | 0 außerhalb des Bereichs |

`src/quality/report.py` führt alle Prüfungen aus, fasst sie zusammen
(`status` ist `fail`, falls eine `error`-Prüfung fehlschlug, sonst `warn`,
falls eine Warnung fehlschlug, sonst `pass`) und persistiert das Ergebnis
sowohl in `logs/dq/<run_id>.json` als auch in `logs/dq/latest.json` —
Letzteres liest `/api/data-quality` und das Ampel-Badge des Dashboards.
CI (`.github/workflows/ci.yml`) lässt den Build scheitern, wenn `status`
`fail` zurückgibt.

## Orchestrierung & Observability

`src/orchestration/pipeline.py` ist dasselbe kleine, abhängigkeitsfreie
`task`/`Flow`-Paar wie im Geodaten-Schwesterprojekt — genug Struktur, um
zu zeigen, wie Retries, strukturiertes Logging und persistierte
Laufmetadaten funktionieren, ohne für ein Projekt dieser Größe einen
Scheduler-Server zu benötigen. Das Vokabular lehnt sich bewusst an
Prefect/Dagster an.

- **`task(name, retries=2, retry_delay_s=2.0)`** umhüllt eine einfache
  Funktion mit Retry-mit-Backoff und Zeitmessung. Eine umhüllte Funktion
  kann einen einfachen Wert oder `(value, summary_dict)` zurückgeben,
  falls sie spezifische Zahlen (Zeilenanzahl, Bytes usw.) im
  Laufdatensatz sichtbar machen möchte.
- **`Flow`** führt eine Sequenz von Aufgaben aus (`flow.run_task(...)`),
  bricht beim ersten Fehlschlag sofort ab (fail-fast) und persistiert bei
  `finish()` einen `RunRecord` nach `logs/runs/<run_id>.json` — plus eine
  einzeilige Zusammenfassung, die an `logs/runs_index.jsonl` angehängt
  wird, für schnelle "zeige letzte Läufe"-Abfragen.

`src/orchestration/flow.py` definiert den eigentlichen 10-Aufgaben-DAG:
`ingest_energy_data, ingest_region_mapping → clean_energy, clean_regions →
build_dim_country, build_dim_year, build_fact_country_year_energy,
build_fact_region_year_summary → load_gold → run_quality_report`.

Ein echter Laufdatensatz sieht so aus (auf zwei Aufgaben gekürzt;
`logs/runs/89eae5c43f1d.json` enthält alle zehn):

```json
{
  "run_id": "89eae5c43f1d",
  "flow_name": "energy_platform_refresh",
  "started_at": "2026-07-25T19:33:13.037907+00:00",
  "finished_at": "2026-07-25T19:33:16.301299+00:00",
  "status": "success",
  "tasks": [
    {
      "name": "ingest_energy_data",
      "status": "success",
      "attempts": 1,
      "duration_s": 1.33,
      "output_summary": {"rows": 23377, "bytes": 9229369, "new_snapshot": true},
      "error": null
    },
    {
      "name": "build_fact_region_year_summary",
      "status": "success",
      "attempts": 1,
      "duration_s": 0.97,
      "output_summary": {"rows": 180, "regions": 5},
      "error": null
    }
  ]
}
```

`/api/runs` und `/api/runs/{run_id}` liefern das aus.

## Serving-API

`src/serving/main.py` — FastAPI, nur lesend, CORS offen, **nur API** (kein
Dashboard hier gemountet — das ist der Streamlit-Prozess unten). Starten
und **http://localhost:8000/docs** für interaktive Live-Docs öffnen. Beim
Start wird eine einzelne dauerhafte, nur lesende DuckDB-Verbindung
geöffnet, statt sich pro Anfrage neu zu verbinden — siehe
[Designentscheidungen](#wichtige-designentscheidungen-und-ihre-kompromisse)
für den Bug, der das motiviert hat.

| Endpunkt | Was er liefert |
|---|---|
| `GET /api/countries` | `dim_country`, alphabetisch |
| `GET /api/countries/{iso_code}/timeseries` | die vollständige Zeitreihe 1990–heute für ein Land |
| `GET /api/regions?year=` | `fact_region_year_summary`, optional auf ein Jahr gefiltert |
| `GET /api/rankings?metric=&year=&n=&ascending=&min_generation_twh=` | Top-/Bottom-N-Länder nach beliebiger Metrik aus `FACT_METRICS`, unter Ausschluss von Netzen unterhalb `min_generation_twh`, damit winzige Länder das Ranking nicht dominieren |
| `GET /api/summary` | globale Eckzahlen: Länderanzahl, Jahresspanne, Gesamterzeugung/-bevölkerung im aktuellsten Jahr, **erzeugungsgewichteter** globaler Erneuerbaren-Anteil im aktuellsten Jahr |
| `GET /api/runs?limit=` | Pipeline-Laufhistorie, neueste zuerst |
| `GET /api/runs/{run_id}` | vollständige Details zu einem Lauf (Timing je Aufgabe, Fehler) |
| `GET /api/data-quality` | letzter Datenqualitätsbericht |
| `GET /api/health` | Liveness-Check |

## Dashboard

`streamlit run src/dashboard/app.py` → **http://localhost:8501**. Liest
DuckDB **direkt**, nicht über die API — das übliche Muster für ein
internes BI-Tool: geringere Latenz und keine Abhängigkeit davon, dass der
API-Prozess läuft. `@st.cache_data(ttl=300)` cacht Abfrageergebnisse für 5
Minuten, damit wiederholte Widget-Interaktionen die Datei nicht
überlasten.

- **Sidebar** — ein Jahresschieberegler (1990 bis zum neuesten geladenen
  Jahr), eine Metrikauswahl (11 kuratierte Metriken mit
  menschenlesbaren Bezeichnungen), ein Mehrfach-Regionenfilter und ein
  **Pipeline-Ampel-Badge** (🟢/🟡/🔴), das denselben `logs/dq/latest.json`
  liest, den auch die API ausliefert — sodass eine defekte
  vorgelagerte Pipeline für einen Bericht-Betrachter sichtbar ist, nicht
  nur für jemanden, der Logs prüft.
- **KPI-Zeile** — global erzeugungsgewichteter Erneuerbaren-Anteil (mit
  Veränderung zum Vorjahr), insgesamt erzeugter Strom, erfasste
  Bevölkerung, erfasste Länder.
- **Weltkarte (Choroplethenkarte)** der gewählten Metrik für das gewählte
  Jahr (`plotly.express.choropleth`), Farbskala automatisch umgekehrt für
  "mehr ist besser"-Metriken (Erneuerbare/kohlenstoffarm/Wind/Solar/
  Wasserkraft) gegenüber "mehr ist schlechter"-Metriken.
- **Top-15-Rangliste** für die gewählte Metrik, unter Ausschluss von
  Netzen unter 1 TWh, damit das Ranking nicht von statistischem Rauschen
  winziger Länder dominiert wird — dieselbe `min_generation_twh`-Schranke,
  die auch `/api/rankings` der API bietet.
- **Regionaler Erzeugungsmix-Vergleich** — ein gestapeltes Balkendiagramm
  der neun `*_share_elec`-Mixspalten je Region, wie oben beschrieben
  erzeugungsgewichtet.
- **Länder-Deep-Dive** — die vollständige Erzeugungsmix-Historie als
  gestapeltes Flächendiagramm für jedes der 220 Länder (standardmäßig
  Deutschland), plus Eckdaten-KPIs für dessen neuestes Jahr.

## Konfiguration

Alles, was sich zwischen einem Laptop-Lauf und einem geplanten/
produktiven Lauf unterscheidet, wird in `config.py` aus
Umgebungsvariablen gelesen, mit lokalen Standardwerten:

| Variable | Standard | Zweck |
|---|---|---|
| `DATA_DIR` | `./data` | Wurzel von Bronze/Silver/Gold |
| `LOG_DIR` | `./logs` | Lauf- und Datenqualitätslogs |
| `DUCKDB_PATH` | `./data/warehouse.duckdb` | eingebettete Warehouse-Datei |
| `POSTGRES_DSN` | nicht gesetzt | z. B. `postgresql://user:pass@host:5432/energyplatform` (Loader noch nicht implementiert — siehe Roadmap) |
| `PORT` | `8000` (api) / `8501` (dashboard) | vom Startbefehl des jeweiligen Dockerfiles verwendet |

`ENERGY_URL`, `REGION_URL`, `FACT_METRICS` und `MIN_YEAR` sind Konstanten
in `config.py`, nicht über Env konfigurierbar, da sie spezifische
veröffentlichte Datensätze und eine Modellierungsentscheidung
identifizieren statt eine deploymentspezifische Einstellung.

## Lokale Ausführung

```bash
pip install -r requirements.txt

python scripts/run_pipeline.py     # erster Lauf baut das Warehouse von Grund auf

uvicorn src.serving.main:app --reload --port 8000     # API
streamlit run src/dashboard/app.py                     # Dashboard
```

Oder mit `make`:

| Ziel | Führt aus |
|---|---|
| `make install` | `pip install -r requirements.txt` |
| `make run` | `python scripts/run_pipeline.py` |
| `make test` | `python -m pytest tests/ -v` |
| `make api` | `uvicorn src.serving.main:app --reload --port 8000` |
| `make dashboard` | `streamlit run src/dashboard/app.py` |
| `make clean` | setzt `data/` und `logs/` wieder auf leer zurück |

Dann **http://localhost:8000/docs** für interaktive API-Docs öffnen, oder
**http://localhost:8501** für das Dashboard.

## Tests & CI

```bash
python -m pytest tests/ -v
```

16 Tests über vier Dateien:

| Datei | Deckt ab |
|---|---|
| `test_schemas.py` | pandera-Schemaverträge (gültige Zeilen, ungültige ISO-Codes, Anteile außerhalb des Bereichs, Jahre außerhalb des Umfangs) |
| `test_aggregate.py` | Korrektheit von `_weighted_mean()` — einschließlich der Eigenschaft, auf die sich die Designbegründung der README stützt: gewichteter und einfacher Mittelwert müssen bei ungleich verteilten Daten tatsächlich *auseinanderlaufen*, nicht nur "die Funktion läuft durch" |
| `test_quality.py` | Korrektheit der Datenqualitätsregeln gegen mit guten/schlechten Daten präparierte Warehouse-Zustände (Länderanzahl, verwaiste Zeilen, veraltete Daten) |
| `test_pipeline_integration.py` | ein echter End-to-End-Lauf gegen die Live-OWID-/GitHub-Quellen in ein isoliertes temporäres Verzeichnis (wird automatisch übersprungen, wenn offline) |

`.github/workflows/ci.yml` führt die Testsuite bei jedem Push/PR auf
`main` aus, führt anschließend die vollständige Pipeline aus und lässt
den Build scheitern, wenn der resultierende Datenqualitätsbericht `fail`
zurückgibt.

## Docker & Deployment

Zwei getrennte Dockerfiles, da API und Dashboard zwei unterschiedliche
langlaufende Prozesse sind:

- **`Dockerfile`** — `python:3.11-slim`, installiert `requirements.txt`,
  startet `uvicorn src.serving.main:app` gebunden an `$PORT` (Standard
  8000).
- **`Dockerfile.dashboard`** — gleiches Basisimage, startet
  `streamlit run src/dashboard/app.py` gebunden an `$PORT` (Standard
  8501).

`docker-compose.yml` startet, gegen ein gemeinsames DuckDB-Volume:

- **`api`** — die FastAPI-App auf Port 8000.
- **`dashboard`** — die Streamlit-App auf Port 8501, liest dasselbe
  gemountete `data/`-Volume direkt.
- **`scheduler`** — das `Dockerfile`-Image, das `run_pipeline.py` alle 6
  Stunden in einer Schleife ausführt (`sleep 21600`), teilt sich dieselben
  Volumes wie die beiden anderen — der einzige Schreiber unter den drei
  Diensten.
- **`postgres`** *(Profil `postgres`, optional über
  `docker compose --profile postgres up`)* — ein Postgres-Container mit
  `src/warehouse/ddl_postgres.sql` als Init-Schema. Nur Schema — siehe
  Roadmap für den Loader.

```bash
docker compose up --build              # api + dashboard + scheduler, DuckDB
docker compose --profile postgres up   # + Postgres (nur Schema)
```

## Modulreferenz

Jedes Modul, aus dem die Plattform besteht, wofür es zuständig ist und
welche öffentlichen Funktionen/Klassen es bereitstellt. Von oben nach
unten gelesen entspricht die Reihenfolge ungefähr dem Weg, den die Daten
durch das System nehmen; `__init__.py`-Dateien sind durchgängig leere
Paketmarkierungen und werden nicht einzeln aufgeführt.

```mermaid
graph LR
    config["config.py"]
    schemas["src/schemas.py"]
    ingestion["src/ingestion/<br/>energy_data · country_mapping"]
    clean["src/transform/clean.py"]
    aggregate["src/transform/aggregate.py"]
    warehouse["src/warehouse/duckdb_loader.py"]
    qchecks["src/quality/checks.py"]
    qreport["src/quality/report.py"]
    orchpipe["src/orchestration/pipeline.py"]
    orchflow["src/orchestration/flow.py"]
    serving["src/serving/main.py"]
    dashboard["src/dashboard/app.py"]
    script["scripts/run_pipeline.py"]

    ingestion --> config
    clean --> schemas
    clean --> config
    aggregate --> config
    warehouse --> config
    qchecks --> warehouse
    qreport --> qchecks
    qreport --> warehouse
    orchflow --> orchpipe
    orchflow --> ingestion
    orchflow --> clean
    orchflow --> aggregate
    orchflow --> warehouse
    orchflow --> qreport
    script --> orchflow
    serving --> warehouse
    serving --> config
    dashboard --> config
```

### `config.py`

Die einzige Quelle der Wahrheit für alles, was sich zwischen einem
Laptop-Lauf und einem geplanten/produktiven Lauf unterscheidet. Keine
Funktionen — nur Modul-Level-Konstanten, die beim Import aus
Umgebungsvariablen gelesen werden: `ROOT`,
`DATA_DIR`/`BRONZE_DIR`/`SILVER_DIR`/`GOLD_DIR`/`LOG_DIR` (alle beim
Import automatisch angelegt), `DUCKDB_PATH`, `POSTGRES_DSN`, die beiden
echten Quell-URLs `ENERGY_URL`/`REGION_URL`, die 27-elementige
`FACT_METRICS`-Liste, die in die Gold-Faktentabelle übernommen wird, und
`MIN_YEAR` (1990). Jedes andere Modul importiert dieses; es selbst
importiert nichts Projektinternes.

### `src/schemas.py`

Die pandera-Datenverträge an der Grenze Bronze→Silver (siehe
[Silver](#silver--validiert--vereinheitlicht)). Stellt zwei
`pandera.DataFrameSchema`-Objekte bereit — `country_schema` (dreistelliger
großgeschriebener `iso_code`, eindeutig, nicht-leerer `country`, nullable
`region`/`sub_region`) und `energy_fact_schema` (`iso_code` + `year` in
`[1990, 2030]`, jede Metrikspalte nullable mit einer `[0, 110]`-
Anteilsprüfung oder einer Nicht-Negativitätsprüfung, jeweils nur bei
vorhandenem Wert angewendet). Reine Deklarationen, keine Funktionen.

### `src/ingestion/` — Bronze-Layer-Connectoren

- **`energy_data.py`**
  - `_fetch(url, timeout=120) -> bytes` — schlanker `urllib`-GET, privat.
  - `_latest_checksum(out_dir) -> str | None` — liest die Checksumme aus
    der neuesten `*.meta.json`, privat; Grundlage der
    Unverändert-Überspringen-Optimierung.
  - `ingest_energy_data() -> tuple[Path, dict]` — lädt `ENERGY_URL`
    herunter, bildet die Checksumme, vergleicht mit `_latest_checksum`;
    schreibt ein neues `data/bronze/energy/*.csv` + `*.meta.json`-Paar nur,
    wenn sich der Inhalt geändert hat, parst mit `pandas` trotzdem zur
    Sicherheit (bricht ab bei weniger als 1000 Zeilen oder fehlender
    `iso_code`-Spalte) und gibt den *aktuellsten* Rohpfad (neu oder
    vorherig) plus eine Zusammenfassung `{rows, bytes, raw_path,
    new_snapshot}` zurück.
- **`country_mapping.py`**
  - `_fetch(url, timeout=60) -> bytes` — gleiches Muster, privat.
  - `ingest_region_mapping() -> tuple[Path, dict]` — lädt `REGION_URL`
    herunter, bildet die Checksumme, schreibt immer ein frisches
    `data/bronze/regions/*.csv` + Meta-Paar (kein
    Unverändert-Überspringen — diese Quelle ist klein und ändert sich
    selten genug, dass der zusätzliche Zustand sich nicht lohnt), parst
    mit `pandas` zur Sicherheit (bricht ab bei leerem Ergebnis oder
    fehlender `alpha-3`-Spalte), gibt Pfad + Zusammenfassung zurück.

### `src/transform/` — Bronze → Silver → Gold

- **`clean.py`** (Bronze → Silver: parsen, filtern, validieren,
  quarantänisieren)
  - `_latest(glob_pattern, directory) -> Path` — findet die zuletzt
    geschriebene Bronze-Datei zu einem Muster, privater Hilfsbaustein für
    beide Funktionen unten.
  - `clean_regions() -> tuple[Path, dict]` — liest die neueste
    Bronze-Regions-CSV, benennt `alpha-3`→`iso_code`/`sub-region`→
    `sub_region` um, verwirft Zeilen ohne ISO-Code, dedupliziert nach
    `iso_code`, validiert gegen `schemas.country_schema`, quarantänisiert
    Fehlschläge, schreibt `data/silver/regions/regions.parquet`.
  - `clean_energy() -> tuple[Path, dict]` — liest die neueste
    Bronze-Energie-CSV, behält nur Zeilen mit nicht-null `iso_code` und
    `year >= config.MIN_YEAR`, wählt `["iso_code", "country", "year"] +
    config.FACT_METRICS`, validiert die Metrikspalten gegen
    `schemas.energy_fact_schema`, quarantänisiert Fehlschläge, hängt die
    `country`-Namensspalte wieder an (beschreibend, nicht Teil des
    validierten Schemas), schreibt `data/silver/energy/energy.parquet`.
  - Beide Funktionen folgen demselben Quarantäne-Muster: Zeilen, die die
    `pandera`-Validierung nicht bestehen, landen in
    `data/silver/<Quelle>/quarantine.json`, statt verworfen oder
    stillschweigend durchgelassen zu werden.
- **`aggregate.py`** (Silver → Gold: das Star-Schema + der gewichtete
  Mart)
  - `SHARE_METRICS` — Modul-Level-Liste jeder `*_share_elec`-Spalte in
    `config.FACT_METRICS`, verwendet vom regionalen Rollup unten.
  - `build_dim_country() -> tuple[Path, dict]` — nimmt den zuletzt
    bekannten nicht-null Ländernamen pro `iso_code` über die gesamte
    Zeitreihe (behandelt seltene Umbenennungen mitten in der Reihe),
    left-joint Region/Subregion aus Silver-Regions, schreibt
    `data/gold/dim_country.parquet`; die Zusammenfassung meldet, wie viele
    Zeilen keinen Regionstreffer hatten.
  - `build_dim_year() -> tuple[Path, dict]` — eine Zeile pro
    unterschiedlichem Jahr in Silver-Energie, mit abgeleitetem `decade`
    und `is_paris_era` (`year >= 2016`), schreibt
    `data/gold/dim_year.parquet`.
  - `build_fact_country_year_energy() -> tuple[Path, dict]` —
    Silver-Energie projiziert auf `["iso_code", "year"] +
    config.FACT_METRICS`, schreibt
    `data/gold/fact_country_year_energy.parquet`.
  - `_weighted_mean(values, weights) -> float` — privat: maskiert Zeilen
    aus, bei denen Wert oder Gewicht null sind oder das Gewicht `<= 0`
    ist, gibt dann `np.average` über den Rest zurück; liefert `NaN`,
    falls nach der Maskierung nichts übrig bleibt. Genau diese Funktion
    prüft [`test_aggregate.py`](#tests--ci-1) darauf, dass sie bei
    ungleich verteilten Daten tatsächlich von einem einfachen Mittelwert
    abweicht.
  - `build_fact_region_year_summary() -> tuple[Path, dict]` — joint die
    Land-Jahr-Fakten mit `dim_country.region`, verwirft Zeilen ohne
    Region, gruppiert nach `(region, year)`, summiert
    `electricity_generation`/`population`, und berechnet jede
    `SHARE_METRICS`-Spalte als **erzeugungsgewichteten** Mittelwert über
    `_weighted_mean(share, electricity_generation)` — siehe
    [Designentscheidungen](#wichtige-designentscheidungen-und-ihre-kompromisse)
    dafür, warum. Schreibt
    `data/gold/fact_region_year_summary.parquet`.

### `src/warehouse/`

- **`duckdb_loader.py`** — der implementierte Loader (eingebettetes
  DuckDB, verwendet in Dev/CI/lokal):
  - `DDL` — die `CREATE TABLE IF NOT EXISTS`-Anweisungen für alle vier
    Warehouse-Tabellen (zwei Dimensionen, zwei Fakten) plus `load_log`.
  - `UPSERT_COLUMNS`, `PRIMARY_KEYS` — Dicts, die eine *generische*
    Upsert-Anweisung pro Tabelle treiben, sodass eine neue Metrikspalte
    nur diese beiden Dicts, die entsprechende `_*_METRIC_COLS`-Liste und
    die DDL erfordert.
  - `get_connection(read_only=False) -> duckdb.DuckDBPyConnection` —
    öffnet (oder erstellt) die DuckDB-Datei unter `config.DUCKDB_PATH`;
    wendet `DDL` nur bei einer Lese-Schreib-Verbindung an (die API öffnet
    beim Start eine nur lesende Verbindung und führt darauf nie `DDL`
    aus).
  - `upsert_table(con, table, parquet_path, run_id) -> int` — ein
    generisches `INSERT ... SELECT ... FROM read_parquet(...) ON
    CONFLICT (<PK>) DO UPDATE` — der in
    [Laden ins Warehouse](#laden-ins-warehouse) beschriebene
    Idempotenzmechanismus — und protokolliert die Zeilenanzahl in
    `load_log`.
  - `load_gold(run_id="manual") -> tuple[None, dict]` — ruft
    `upsert_table` für alle vier Gold-Parquet-Dateien auf, falls
    vorhanden, gibt `{table_name: row_count}` zurück.
- **`ddl_postgres.sql`** — *kein Python* — das entsprechende
  Produktionsschema für Postgres 14+: Fremdschlüssel von beiden
  Faktentabellen zu ihren Dimensionen, `CHECK`-Constraints auf den
  Anteilsspalten, und Indizes auf `fact_country_year_energy(year)` /
  `(iso_code)`. Wird manuell angewendet (`psql $POSTGRES_DSN -f
  src/warehouse/ddl_postgres.sql`); noch kein Python-Loader zielt darauf
  — siehe [Roadmap](#roadmap-ehrliche-nächste-schritte-nicht-umgesetzt).

### `src/quality/`

- **`checks.py`**
  - `CheckResult` — ein kleines `dataclass` (`name`, `passed`, `detail`,
    `severity`).
  - `_check(name, passed, detail, severity="error") -> CheckResult` —
    Konstruktor-Hilfsfunktion, privat.
  - `run_all_checks(con) -> list[CheckResult]` — führt die 11 in
    [Datenqualität](#datenqualität) aufgeführten Prüfungen gegen eine
    offene Warehouse-Verbindung aus und gibt jedes Ergebnis zurück (nicht
    nur die Fehlschläge).
  - `summarize(results) -> dict` — reduziert die Liste auf die von der
    API ausgelieferte Berichtsform: Zähler, Gesamtstatus
    (`fail`/`warn`/`pass`) und die vollständige Liste je Prüfung.
- **`report.py`**
  - `run_quality_report(run_id="manual") -> tuple[Path, dict]` — öffnet
    eine Verbindung, ruft `run_all_checks` + `summarize` auf, schreibt das
    Ergebnis sowohl nach `logs/dq/<run_id>.json` (dieser Lauf, für die
    Historie) als auch nach `logs/dq/latest.json` (bei jedem Lauf
    überschrieben, das, was `/api/data-quality` und das Ampel-Badge des
    Dashboards tatsächlich lesen), gibt eine verdichtete Zusammenfassung
    `{status, failed_errors, failed_warnings}` für den Laufdatensatz
    zurück.

### `src/orchestration/`

- **`pipeline.py`** — die generischen `task`/`Flow`-Grundbausteine, ohne
  Kenntnis der spezifischen Pipeline dieses Projekts (in der Form
  identisch mit der Kopie im Geodaten-Schwesterprojekt):
  - `TaskResult` — `dataclass` (`name`, `status`, `attempts`,
    `duration_s`, `output_summary`, `error`).
  - `RunRecord` — `dataclass` (`run_id`, `flow_name`, `started_at`,
    `finished_at`, `status`, `tasks`) mit einem `to_dict()` zur
    JSON-Serialisierung.
  - `task(name=None, retries=2, retry_delay_s=2.0)` — eine
    Decorator-Fabrik; die umhüllte Funktion erhält kostenlos
    Retry-mit-fixer-Verzögerung, Zeitmessung und strukturiertes Logging
    und gibt immer `(value, TaskResult)` zurück, unabhängig davon, was die
    umhüllte Funktion zurückgibt.
  - `Flow` — `__init__(name)` erzeugt eine `run_id` (`uuid4().hex[:12]`);
    `run_task(task_callable, *args, **kwargs)` führt eine dekorierte
    Aufgabe aus, hängt ihr `TaskResult` an und lässt den gesamten Flow
    beim ersten Aufgabenfehlschlag sofort abbrechen; `finish()`
    finalisiert Status + Zeitstempel und ruft `_persist()` auf;
    `_persist()` schreibt `logs/runs/<run_id>.json` und hängt eine
    einzeilige Zusammenfassung an `logs/runs_index.jsonl` an.
- **`flow.py`** — der eigentliche DAG für *diese* Plattform:
  - Umhüllt jede Ingestion-/Clean-/Aggregate-/Load-/Quality-Funktion aus
    den obigen Modulen mit `task(...)` und gibt jeder einen stabilen Namen
    (`t_ingest_energy`, `t_clean_regions`,
    `t_build_fact_region_year_summary` usw.); `t_load_gold` und
    `t_run_quality_report` verwenden `retries=1`/`0`, da ein erneuter
    Versuch bei einem Ladevorgang oder einem nur lesenden Bericht selten
    hilft.
  - `run_pipeline() -> dict` — baut einen `Flow` namens
    `"energy_platform_refresh"`, führt alle 10 Aufgaben in
    Abhängigkeitsreihenfolge aus (ingest → clean → aggregate → load →
    quality), gibt `flow.finish().to_dict()` zurück.
  - `if __name__ == "__main__":` — erlaubt es, das Modul direkt
    auszuführen (`python -m src.orchestration.flow`), nicht nur über
    `scripts/run_pipeline.py`.

### `src/serving/`

- **`main.py`** — die in [Serving-API](#serving-api-1) vollständig
  beschriebene FastAPI-Anwendung: baut die `app` mit einem
  `lifespan`-Kontextmanager, der beim Start die einzelne dauerhafte, nur
  lesende Verbindung öffnet und beim Herunterfahren schließt, fügt offene
  CORS-Middleware hinzu, definiert `_query()`/`_query_one()`
  (Lock-geschützte Abfrage-Hilfsfunktionen, die von jeder Route verwendet
  werden und beide `503` auslösen, falls das Warehouse noch nicht
  existiert), sowie die 9 `/api/*`-Routen-Handler. Kein
  Static-File-Mount und keine `/`-Route — anders als beim
  Geodaten-Schwesterprojekt ist das Dashboard hier ein vollständig
  getrennter Prozess, keine von dieser App ausgelieferten Dateien.

### `src/dashboard/`

- **`app.py`** — das in [Dashboard](#dashboard-1) vollständig
  beschriebene Streamlit-Reporting-Dashboard: `get_con()` (gecachte,
  nur lesende DuckDB-Verbindung, ruft `st.stop()` mit einer hilfreichen
  Meldung auf, falls das Warehouse noch nicht existiert), `q()` (eine mit
  `@st.cache_data(ttl=300)` umhüllte Abfrage-Hilfsfunktion), die Sidebar
  (Jahresschieberegler, Metrikauswahl, Regionen-Mehrfachfilter,
  Pipeline-Ampel-Badge, das `logs/dq/latest.json` liest), die KPI-Zeile
  (global erzeugungsgewichteter Erneuerbaren-Anteil mit
  Vorjahresveränderung), die Weltkarte (`plotly.express.choropleth`,
  Farbskalenrichtung je nach Metrik gewählt), das Top-15-Rangliste-
  Balkendiagramm, den regionalen gestapelten Erzeugungsmix und den
  Länder-Deep-Dive (gestapelte Flächen-Mix-Historie + Eckdaten-KPIs des
  neuesten Jahres, standardmäßig Deutschland, falls vorhanden).
  `METRIC_LABELS` und `MIX_COLUMNS` sind die Modul-Level-Nachschlage-
  tabellen, die Beschriftungen und konsistente Farben über alle vier
  Diagramme hinweg steuern.

### `scripts/run_pipeline.py`

Der CLI-Einstiegspunkt und das Cron-/Scheduler-Ziel. `main()`: ruft
`orchestration.flow.run_pipeline()` auf, gibt pro Aufgabe eine
OK/FAIL-Zeile mit Dauer und Zusammenfassung/Fehler aus, beendet sich mit
Status `1`, falls der Lauf fehlgeschlagen ist (damit ein Cron-Wrapper
oder CI-Schritt das erkennen kann).

### `tests/`

Siehe [Tests & CI](#tests--ci-1) für die vollständige Tabelle; kurz
zusammengefasst, eine Datei je Thema: `test_schemas.py`
(pandera-Verträge), `test_aggregate.py` (Korrektheit des gewichteten
Mittelwerts, einschließlich der tatsächlichen Abweichung von einem
einfachen Mittelwert), `test_quality.py` (Korrektheit der
Datenqualitätsregeln gegen präparierte Daten), `test_pipeline_integration.py`
(ein echter End-to-End-Lauf, netzwerkabhängig).

## Wichtige Designentscheidungen (und ihre Kompromisse)

- **Zwei Konsumenten, ein Warehouse.** Das Dashboard fragt DuckDB direkt
  ab (geringere Latenz, keine Abhängigkeit davon, dass die API läuft —
  das übliche Muster für ein internes BI-Tool); die API ist der
  Integrationspunkt für andere Dienste. Beide sind nur lesend gegen
  dieselbe Datei; die Pipeline/der Scheduler ist der einzige Schreiber.
  Das ist die eine strukturelle Stelle, an der dieses Projekt vom
  Geodaten-Schwesterprojekt abweicht, das sein Dashboard als statische
  Dateien direkt auf der API mountet.
- **Ein echter Bug, sauber gefunden und behoben, nicht überdeckt.**
  Eine Neuverbindung zu DuckDB pro API-Anfrage verursachte unter Last
  einen sporadischen Segfault (mit einem Stresstest verifiziert — kein
  einmaliger Ausreißer). Behoben durch den Wechsel zu einer einzelnen
  dauerhaften **nur lesenden** Verbindung, die beim Start geöffnet wird,
  mit einem Lock um die Abfrageausführung, da FastAPI synchrone Endpunkte
  über mehrere Worker-Threads hinweg ausführen kann. Das ist unabhängig
  vom Bug auch einfach die bessere Praxis — günstiger als eine
  Neuverbindung pro Anfrage, und es sorgt dafür, dass die
  Schreibverbindung des Schedulers und die Leseverbindung der API nie um
  die Dateisperre konkurrieren.
- **Erzeugungsgewichtete regionale Rollups statt einfacher
  Länderdurchschnitte.** Ein einfacher Mittelwert von
  `renewables_share_elec` über Europa würde Island (winziges Netz, ~100 %
  erneuerbar) die Zahl genauso stark bewegen lassen wie Deutschland
  (riesiges Netz). `fact_region_year_summary` gewichtet stattdessen mit
  der `electricity_generation` jedes Landes — siehe `_weighted_mean()` in
  `src/transform/aggregate.py` und die Tests in `tests/test_aggregate.py`,
  die belegen, dass gewichteter und einfacher Mittelwert tatsächlich
  auseinanderlaufen, nicht nur, dass die Funktion durchläuft.
- **Nullable Metriken sind eine Modellierungsentscheidung, keine
  Abkürzung.** OWIDs eigene Daten sind für viele Länder-Jahre tatsächlich
  lückenhaft (ein kleiner Inselstaat mag 1994 schlicht keinen
  `solar_share_elec`-Wert haben). Das Schema macht jede Metrik außer den
  Schlüsseln nullable und erzwingt Bereichsprüfungen nur bei vorhandenem
  Wert — diese Zeilen zu verwerfen würde den Datensatz stillschweigend
  zugunsten größerer, besser erfasster Volkswirtschaften verzerren.
  Passend dazu ist die `renewables_share_completeness`-Prüfung ein `warn`,
  kein `error`: fehlende Daten sind hier erwartbar, kein Defekt.
  Anteilsspalten werden gegen `[0, 110]` geprüft, nicht `[0, 100]`, da
  eine Handvoll Quellzeilen 100 durch Rundungs-/Definitionseigenheiten
  legitim überschreitet — dokumentiert, statt stillschweigend
  abgeschnitten.
- **Checksummen-gesteuerte Bronze-Snapshots für die große, sich langsam
  ändernde Quelle.** Der OWID-Datensatz aktualisiert sich einige Male im
  Jahr, nicht kontinuierlich. Bronze schreibt nur dann eine neue
  Snapshot-Datei, wenn sich der Inhalt seit dem letzten Lauf tatsächlich
  geändert hat (`ingest_energy_data()` bildet zuerst die Checksumme der
  Antwort) — sonst würde jeder Lauf Bronze mit hunderten byteidentischen
  9-MB-CSVs füllen. Die kleine ISO-Zuordnungsquelle überspringt diese
  Optimierung bewusst: Sie ist günstig genug und ändert sich selten
  genug, dass sich der zusätzliche Zustand nicht lohnt.
- **DuckDB für Dev/CI, Postgres-DDL für die Produktion, ehrlich
  abgegrenzt.** Derselbe Trade-off wie beim Geodaten-Schwesterprojekt:
  DuckDB braucht keinen Server, was `make test` und CI schnell hält, und
  sein SQL ist nah genug an Postgres, dass der Übergang vor allem ein
  neues Loader-Modul ist, kein Redesign. `src/warehouse/ddl_postgres.sql`
  definiert das Produktionsschema (Fremdschlüssel, `CHECK`-Constraints,
  Indizes) — **Hinweis: der Postgres-Loader selbst ist noch nicht
  implementiert**, nur das Schema und das Docker-Compose-Gerüst. Siehe
  Roadmap.
- **Ein selbstgebauter `task`/`Flow`-Orchestrator statt Airflow/Prefect.**
  Genug Struktur, um Retries, strukturiertes Logging und persistierte
  Laufmetadaten zu zeigen, ohne für ein Projekt dieser Größe einen
  Scheduler-Server zu benötigen. Das Vokabular lehnt sich bewusst an
  Prefect/Dagster an; der Wechsel zu einem der beiden wäre eine Frage
  anderer Decorators auf denselben Funktionen, kein Neuschreiben.

## Roadmap (ehrliche nächste Schritte, nicht umgesetzt)

- `src/warehouse/postgres_loader.py` — dieselbe
  `upsert_table()`/`load_gold()`-Schnittstelle wie der DuckDB-Loader, für
  `POSTGRES_DSN`, sodass `config.py` bereits die einzige Stelle ist, die
  entscheidet, welches Backend läuft.
- Eine zweite, sich schneller ändernde Quelle (z. B. tägliche
  Großhandelsstrompreise), damit die "wann hat sich das zuletzt
  geändert"-Geschichte interessanter wird als eine jährliche/
  zweijährliche statistische Veröffentlichung.
- Authentifizierung für die API (aktuell offen, entsprechend dem Umfang
  des Geodaten-Schwesterprojekts — für eine Portfolio-Demo in Ordnung,
  nicht für die Produktion).
