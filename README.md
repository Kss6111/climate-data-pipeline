# Climate Data Pipeline for Agricultural Weather Intelligence

Working climate data pipeline for California's Central Valley. The pipeline pulls weather and agronomic signals from three public APIs, validates the data, loads raw records into Snowflake, transforms them with dbt, runs through Airflow, and shows the final tables in a Streamlit dashboard.

The target location is California Central Valley at latitude `36.7783`, longitude `-119.4179`, with NOAA station `USW00093193` used as the station-observation reference.

## Why This Matters

Agricultural decisions depend on trusted daily weather signals: heat stress, cold snaps, precipitation, soil moisture, evapotranspiration, wind, and solar radiation. In practice, climate APIs often differ in file format, freshness, units, missing values, and measurement method.

This project keeps the source data visible, validates raw inputs, joins only comparable dates, and builds clean tables for dashboards and model features.

## Architecture

```text
Open-Meteo API        NASA POWER API        NOAA CDO API
JSON raw landing      CSV raw landing       Parquet raw landing
      |                    |                     |
      +--------- Python ingestion + retry + validation --------+
                                |
                                v
                         Snowflake RAW schema
                                |
                                v
                         dbt STAGING views
                                |
                                v
                    dbt INTERMEDIATE reconciliation
                                |
                                v
      +----------------------- dbt MARTS -----------------------+
      |                         |                               |
mart_climate_daily   mart_climate_data_quality   mart_climate_features_daily
      |                         |                               |
      +------------------- Streamlit dashboard -----------------+

Airflow LocalExecutor orchestrates ingestion, validation, dbt, and completion logging.
```

## Tech Stack

| Layer | Technology |
| --- | --- |
| Language | Python 3.11 |
| Warehouse | Snowflake |
| Transformation | dbt Core + dbt-snowflake |
| Validation | Local validation suites and HTML reports |
| Orchestration | Apache Airflow with LocalExecutor |
| Dashboard | Streamlit + Plotly |
| Local runtime | Docker Compose |
| Shell | PowerShell on Windows 11 |

## Data Sources

| Source | API | Raw format | Notes |
| --- | --- | --- | --- |
| Open-Meteo | `archive-api.open-meteo.com` and forecast endpoint | JSON | Archive endpoint provides complete historical daily weather. Forecast hourly soil layers are used to approximate 0-7 cm soil moisture from supported 0-1 cm, 1-3 cm, and 3-9 cm layers. |
| NASA POWER | Daily point API | CSV | Requested directly as CSV. Parser skips metadata rows, handles `YEAR,DOY`, drops `-999` sentinels, and keeps the latest valid 90 rows. |
| NOAA CDO/NCEI | CDO v2 API | Parquet | JSON station observations are flattened, pivoted by datatype, saved as Parquet, and loaded to Snowflake. Uses `GHCND:USW00093193`. |

## Project Layout

```text
climate-data-pipeline/
|-- airflow/
|   `-- dags/
|       `-- climate_pipeline_dag.py
|-- data/
|   |-- raw/
|   `-- validated/
|-- dbt_project/
|   |-- models/
|   |   |-- staging/
|   |   |-- intermediate/
|   |   `-- marts/
|   |-- tests/
|   |-- dbt_project.yml
|   `-- profiles.yml
|-- expectations/
|-- ingestion/
|   |-- open_meteo/
|   |-- nasa_power/
|   |-- noaa/
|   `-- common.py
|-- streamlit_app/
|   `-- app.py
|-- .env.example
|-- docker-compose.yml
|-- requirements.txt
`-- README.md
```

## Environment Setup

From PowerShell:

```powershell
cd C:\Users\Krutarth\climate-data-pipeline
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Create a local `.env` file:

```powershell
Copy-Item .env.example .env
notepad .env
```

Expected variables:

```env
SNOWFLAKE_ACCOUNT=
SNOWFLAKE_USER=
SNOWFLAKE_PASSWORD=
SNOWFLAKE_ROLE=SYSADMIN
SNOWFLAKE_DATABASE=CLIMATE_DB
SNOWFLAKE_WAREHOUSE=COMPUTE_WH
SNOWFLAKE_SCHEMA=RAW
NOAA_API_KEY=
```

Never commit real `.env` secrets.

## Snowflake Setup

The ingestion helper can create the database and schemas if the configured role has privileges:

```powershell
@'
from ingestion.common import get_snowflake_connection, initialize_snowflake

conn = get_snowflake_connection()
try:
    initialize_snowflake(conn)
    print("Snowflake database and schemas are ready.")
finally:
    conn.close()
'@ | python -
```

Created objects:

```text
CLIMATE_DB.RAW
CLIMATE_DB.STAGING
CLIMATE_DB.INTERMEDIATE
CLIMATE_DB.MARTS
```

## Manual Pipeline Run

Run ingestion one source at a time:

```powershell
python -m ingestion.open_meteo.ingest
python -m ingestion.nasa_power.ingest
python -m ingestion.noaa.ingest
```

Each ingestion job:

- fetches API data with retry logic
- saves timestamped raw files locally
- parses source-specific formats
- writes an HTML validation report to `data/validated/`
- loads parsed rows into Snowflake `RAW`

Run dbt:

```powershell
Get-Content .env | ForEach-Object { if ($_ -match '^\s*([^#][^=]+)=(.*)$') { [Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim(), 'Process') } }
dbt run --project-dir dbt_project --profiles-dir dbt_project
dbt test --project-dir dbt_project --profiles-dir dbt_project
```

Current verified dbt result:

```text
7 models built
34 dbt tests passing
```

## dbt Lineage

```text
RAW.RAW_OPEN_METEO
RAW.RAW_NASA_POWER      -> staging models -> int_climate_unified -> marts
RAW.RAW_NOAA
```

Marts:

| Model | Purpose |
| --- | --- |
| `mart_climate_daily` | Daily mart using only the common three-source date window. |
| `mart_climate_data_quality` | Source coverage, freshness, null counts, completeness, and disagreement profile. |
| `mart_climate_features_daily` | Rolling climate features such as growing degree days, dry spells, rolling precipitation, and temperature averages. |

Important dbt tests:

- not-null dates and temperatures
- unique mart dates
- accepted source values
- temperature max greater than temperature min
- complete `3/3` source coverage in the final mart
- non-negative precipitation
- non-negative feature spell lengths

## Data Quality Findings

Key source behaviors discovered during implementation:

- Open-Meteo's forecast endpoint did not provide reliable historical daily temperature rows for the full requested window, so historical daily weather uses the archive endpoint.
- Open-Meteo does not provide the requested daily `soil_moisture_0_to_7cm` variable directly, so the pipeline approximates it from supported hourly soil layers.
- NASA POWER CSV includes metadata rows before the actual data header and uses `YEAR,DOY`.
- NASA POWER may return `-999` missing-value sentinels near the most recent dates, so the ingestion requests a wider window and keeps the latest 90 valid rows.
- NOAA CDO with `units=metric` returns metric values directly, so the pipeline does not divide NOAA values by ten.
- Source disagreement is expected because the three inputs represent different products: gridded model data, reanalysis data, and physical station observations.

The final analytics mart is restricted to dates available from all three sources. In the verified run, the common window was:

```text
2026-02-20 to 2026-05-16
86 common-window rows
100% complete source coverage
```

## Airflow Orchestration

Run Airflow locally:

```powershell
$env:AIRFLOW_UID="50000"
docker compose up airflow-init
docker compose up
```

Open:

```text
http://localhost:8080
```

Default login:

```text
username: admin
password: admin
```

DAG:

```text
climate_data_pipeline
```

Task flow:

```text
ingest_open_meteo   -> validate_open_meteo
ingest_nasa_power   -> validate_nasa_power
ingest_noaa         -> validate_noaa

all validations -> run_dbt_staging -> run_dbt_intermediate -> run_dbt_marts -> notify_complete
```

The DAG was verified locally with all tasks succeeding.

## Streamlit Dashboard

Live dashboard:

```text
https://climate-data-pipeline-e26xtsp8ekpcefqjmkhpry.streamlit.app/
```

Run:

```powershell
Get-Content .env | ForEach-Object { if ($_ -match '^\s*([^#][^=]+)=(.*)$') { [Environment]::SetEnvironmentVariable($matches[1].Trim(), $matches[2].Trim(), 'Process') } }
streamlit run streamlit_app/app.py
```

Dashboard pages:

- Overview
- Temperature Trends
- Precipitation Analysis
- Agricultural Variables
- Source Comparison
- Data Quality
- Model Features
- Anomaly Report

Snowflake reads are cached with `st.cache_data(ttl=3600)`.

## Screenshots

Dashboard overview:

![Dashboard overview](docs/screenshots/dashboard-overview.png)

Data quality:

![Data quality](docs/screenshots/dashboard-data-quality.png)

Source comparison:

![Source comparison](docs/screenshots/dashboard-source-comparison.png)

Model features:

![Model features](docs/screenshots/dashboard-model-features.png)

Airflow DAG:

![Airflow DAG](docs/screenshots/airflow-dag-graph.png)

## Architecture Decisions

| Decision | Reason |
| --- | --- |
| Use different raw formats by source | Demonstrates realistic ingestion across JSON, CSV, and Parquet. |
| Save raw files before loading | Preserves reproducibility and auditability. |
| Validate before warehouse load | Prevents obviously broken batches from entering Snowflake. |
| Keep source-level columns in the mart | Makes source disagreement visible. |
| Restrict final mart to common dates | Ensures dashboard metrics and model features compare like-for-like source coverage. |
| Add feature mart | Supports downstream forecasting and risk analysis. |
| Use Airflow LocalExecutor | Keeps orchestration realistic while remaining simple for local development. |

## Production Deployment Path

Potential production extensions:

- Store raw landed files in Amazon S3 instead of local disk.
- Use AWS Secrets Manager or Snowflake key-pair authentication for secrets.
- Run orchestration on MWAA, ECS, or Kubernetes.
- Add Snowflake external stages for raw file loading.
- Add freshness alerts for stale API sources.
- Add CI for Python syntax checks, dbt parse, dbt tests, and DAG import validation.
- Add incremental dbt models and merge/upsert logic for larger historical windows.
- Add ML anomaly detection and additional growing regions.

## Notes

This is a local portfolio project built to show real data engineering issues in climate APIs: source lag, missing values, units, date alignment, source disagreement, and feature tables.
