# Earthquake & Weather Data Platform

An end-to-end data platform that ingests live earthquake data from the
[USGS Earthquake API](https://earthquake.usgs.gov/earthquakes/feed/v1.0/),
enriches each event with current weather from the
[Open-Meteo API](https://open-meteo.com/en/docs), and publishes normalized and
analytics-ready datasets.

The project supports two execution targets:

- **Local Python and SQLite** for development, testing, and demos.
- **Databricks, Delta Lake, and PySpark** for a Medallion architecture
  (Bronze → Silver → Gold).

## Architecture

```mermaid
flowchart LR
    USGS[USGS API] --> ING[Ingestion]
    OM[Open-Meteo API] --> ING
    ING --> LZ[Landing zone<br/>raw JSON]
    LZ --> BR[Bronze]
    BR --> SI[Silver<br/>3NF, deduplication, DQ]
    SI --> GO[Gold<br/>star schema]
    GO --> DASH[Dashboard]
    WF{{Databricks Workflow}} -. hourly .-> ING
```

## Features

| Capability | Implementation |
| --- | --- |
| API ingestion with retries, exponential backoff, and rate-limit handling | [`src/ingest.py`](src/ingest.py), [`databricks/01_ingest_to_landing.py`](databricks/01_ingest_to_landing.py) |
| Raw JSON landing zone | [`landing_zone/`](landing_zone/) |
| Normalized 3NF model | [`sql/create_tables.sql`](sql/create_tables.sql), [`docs/er_diagram.md`](docs/er_diagram.md) |
| Deduplication of recurring or updated events | [`docs/deduplication_strategy.md`](docs/deduplication_strategy.md) |
| Gold star schema and transformations | [`sql/transform_star.sql`](sql/transform_star.sql), [`docs/star_schema.md`](docs/star_schema.md) |
| Data-quality checks and quarantine | [`src/quality.py`](src/quality.py), [`docs/data_quality.md`](docs/data_quality.md) |
| Databricks orchestration | [`databricks/job.json`](databricks/job.json) |
| Dashboard queries | [`dashboard/dashboard_queries.sql`](dashboard/dashboard_queries.sql) |
| Automated tests | [`tests/`](tests/), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

## Repository layout

```text
src/                 Local ingestion, loading, transformation, and quality scripts
sql/                 SQLite schema and transformation SQL
databricks/          Databricks notebooks and Workflow definition
dashboard/           Dashboard SQL queries
docs/                Architecture, schemas, quality, and setup documentation
landing_zone/        Raw API responses
tests/               Pytest suite and synthetic sample data
data/                Local SQLite databases
requirements.txt     Runtime dependencies
requirements-dev.txt Development and test dependencies
```

## Local setup

Requires Python 3.10 or newer.

### 1. Create an environment and install dependencies

```bash
python -m venv .venv

# macOS/Linux
source .venv/bin/activate

# Windows PowerShell
.venv\Scripts\Activate.ps1

pip install -r requirements-dev.txt
```

### 2. Configure optional environment variables

The APIs used by this project are keyless. Copy [`.env.example`](.env.example)
to `.env` only if you need to override the default Open-Meteo configuration.
Never commit `.env`.

### 3. Run the pipeline

```bash
# Fetch live data, load the normalized model, build the star schema,
# and run data-quality checks.
python src/run_pipeline.py

# Run the offline test suite.
pytest -q

# Run an offline demo using the bundled synthetic samples.
python src/run_pipeline.py \
  --skip-ingest \
  --landing tests/sample_data \
  --db data/demo.db
```

Run individual stages when needed:

```bash
python src/ingest.py --feed all_day --max-quakes 25
python src/load_normalized.py
python src/transform_star.py
python src/quality.py
```

Inspect the local database with SQLite:

```bash
sqlite3 data/quake_weather.db \
  "SELECT * FROM fact_earthquake_weather LIMIT 5;"
```

See [`landing_zone/README.md`](landing_zone/README.md) for the raw response
file layout.

## Databricks

Follow [`docs/databricks_setup.md`](docs/databricks_setup.md) to:

1. Import the repository as a Databricks Git folder.
2. Run notebooks `01_ingest_to_landing` through `05_data_quality`.
3. Create and schedule the Workflow defined in [`databricks/job.json`](databricks/job.json).
4. Build a dashboard from [`dashboard/dashboard_queries.sql`](dashboard/dashboard_queries.sql).

For the design overview, see [`docs/architecture.md`](docs/architecture.md).

## Screenshots

### Published Dashboard (`Earthquake & Weather Analytics`)
![Published Databricks Dashboard](docs/images/dashboard.png)

### Databricks Workflow DAG (`quake-weather-medallion-pipeline`)
![Databricks Workflow DAG](docs/images/workflow_dag.png)

### Databricks Workflow Runs
![Databricks Workflow Runs](docs/images/workflow_runs.png)

### Databricks Workspace Notebooks
![Databricks Workspace Notebooks](docs/images/databricks_workspace.png)

## Data model

- **Silver (3NF):** `earthquake_event`, `weather_observation`, `place → region`,
  `network`, `magnitude_type`, `event_type`, and `weather_code`.
- **Gold (star schema):** `fact_earthquake_weather` at the grain of one
  earthquake and its latest weather observation, with `dim_date`, `dim_time`,
  `dim_location`, `dim_network`, `dim_magnitude_class`, and
  `dim_weather_condition`.

## Limitations

- Weather represents current conditions at ingestion time, not conditions at
  the time of the earthquake. Historical alignment would require Open-Meteo's
  archive API and each event's date.
- Region is parsed from USGS's free-text `place` field. A reverse geocoder
  would provide more precise country and region names.
- The Gold layer is rebuilt on each run. Large-scale deployments should use an
  incremental `MERGE`.

## Data sources

- [USGS Earthquake Feeds](https://earthquake.usgs.gov/earthquakes/feed/v1.0/)
- [Open-Meteo Forecast API](https://open-meteo.com/en/docs)

Open-Meteo's free tier is for non-commercial use; please provide attribution.
