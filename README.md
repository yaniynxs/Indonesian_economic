# Indonesian Economic ETL

A data pipeline for collecting, cleaning and loading Indonesian economic data into PostgreSQL. The project uses Apache Airflow to orchestrate daily data ingestion and also includes a standalone Python ETL programme for several public and authenticated data sources.

## Features

- Fetches annual Indonesian macroeconomic indicators from the World Bank.
- Loads the GDP growth and inflation data for Indonesia and nine ASEAN countries.
- Stores data in PostgreSQL with composite primary keys and upsert behaviour.
- Runs on a daily schedule through an Apache Airflow DAG.
- Supports optional BPS Statistics Indonesia, Satu Data Indonesia and Sectors IDX data through the standalone ETL script.
- Uses Docker Compose for the Airflow and PostgreSQL services.

## Architecture

The repository contains two main implementation paths:

1. **Airflow DAG**: `dags/idn_economy_dag.py`
   - `etl_world_bank`: loads annual World Bank indicators for Indonesia.
   - `etl_asean_macro`: loads GDP growth and inflation for the ASEAN countries defined in the DAG.
   - Runs daily and retries failed tasks twice.

2. **Standalone ETL**: `Indonesian_economic.py`
   - Extracts World Bank, BPS, Satu Data Indonesia and Sectors IDX data.
   - Cleans and normalises the data with pandas.
   - Creates PostgreSQL tables and upserts records using SQLAlchemy.

## Prerequisites

- Docker with Docker Compose
- Python 3.10 or newer
- A PostgreSQL database, or Docker Compose for a local target database
- Optional API credentials:
  - `BPS_API_KEY` for BPS WebAPI
  - `SECTORS_API_KEY` for Sectors Financial API

## Install and run Airflow

This project runs Apache Airflow 3.0.6 in Docker, so a separate local Airflow `pip` installation is not needed. Install Docker Engine and the Docker Compose plugin, then from the repository root create the `.env` file below. Compose pulls the Airflow and PostgreSQL images; the `airflow-init` service initialises Airflow's metadata database on the first start.

The main `docker-compose.yml` starts:

| Service | Purpose | Port |
| --- | --- | --- |
| `postgres-airflow` | Metadata database for Airflow | Internal only |
| `postgres-target` | PostgreSQL target database | `5435` on the host |
| `airflow-api` | Airflow API server and web interface | `8081` on the host |
| `airflow-scheduler` | Airflow task scheduler | Internal only |
| `airflow-dag-processor` | Airflow DAG processor | Internal only |

Create an `.env` file in the repository root:

```dotenv
POSTGRES_USER=postgres
POSTGRES_PASSWORD=change-me
POSTGRES_DB=indonesia_economy
TARGET_PG_URI=postgresql+psycopg2://postgres:change-me@postgres-target:5432/indonesia_economy
BPS_API_KEY=
SECTORS_API_KEY=
```

Pull the images and start the services:

```bash
docker compose pull
docker compose up -d
```

Check that the services are running:

```bash
docker compose ps
```

Open Airflow at [http://localhost:8081](http://localhost:8081). The Compose configuration sets the local development login to `admin` / `admin`; change this before using the deployment anywhere accessible to others. The DAG is mounted from `dags/` and should appear as `indonesia_economic_etl`.

Stop the environment:

```bash
docker compose down
```

To remove the PostgreSQL data volumes as well:

```bash
docker compose down -v
```

## Airflow schedule

The `indonesia_economic_etl` DAG:

- Starts from 1 January 2024.
- Runs once per day with `@daily`.
- Does not backfill missed runs because `catchup=False`.
- Executes the World Bank task before the ASEAN macroeconomic task.
- Retries each task twice, with a two-minute retry delay.

The task loads data into these PostgreSQL tables:

| Table | Primary key |
| --- | --- |
| `wb_macro_annual` | `country_code`, `year` |
| `asean_macroeconomic` | `country_code`, `year` |

## Standalone Python ETL

> **Development status:** the standalone `run_unified_etl` orchestration is currently unfinished; the file ends after creating the tables and preparing the World Bank extraction. The Airflow DAG is the complete, runnable pipeline in the repository.

Install the Python dependencies:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install pandas requests sqlalchemy psycopg2-binary
```

Set the target database and optional credentials:

```bash
export PG_URI="postgresql+psycopg2://postgres:change-me@localhost:5435/indonesia_economy"
export BPS_API_KEY="your-bps-api-key"
export SECTORS_API_KEY="your-sectors-api-key"
```

Run the programme:

```bash
python Indonesian_economic.py
```

The standalone script creates or updates:

| Table | Contents |
| --- | --- |
| `wb_macro_annual` | Indonesian GDP growth, inflation and unemployment |
| `bps_stats_raw` | BPS dynamic table values |
| `satudata_catalog` | Satu Data Indonesia dataset catalogue entries |
| `idx_equities_daily` | Daily IDX equity prices and market data |

## Environment variables

| Variable | Used by | Required | Purpose |
| --- | --- | --- | --- |
| `TARGET_PG_URI` | Airflow DAG | Yes | PostgreSQL SQLAlchemy connection URI |
| `PG_URI` | Standalone ETL | No | Target database URI; defaults to a local PostgreSQL instance |
| `BPS_API_KEY` | Standalone ETL | No | Authenticates BPS WebAPI requests |
| `SECTORS_API_KEY` | Standalone ETL | No | Authenticates Sectors IDX API requests |
| `POSTGRES_USER` | Docker Compose | Yes | PostgreSQL username |
| `POSTGRES_PASSWORD` | Docker Compose | Yes | PostgreSQL password |
| `POSTGRES_DB` | Docker Compose | Yes | PostgreSQL target database name |

If `BPS_API_KEY` or `SECTORS_API_KEY` is absent, the corresponding standalone extraction is skipped with a warning.

## Data sources

- [World Bank Open Data](https://api.worldbank.org/v2/)
- [BPS Statistics Indonesia](https://bps.go.id/)
- [Satu Data Indonesia](https://data.go.id/)
- [Sectors Financial](https://sectors.app/)

## Repository structure

```text
.
├── Indonesian_economic.py       # Standalone multi-source ETL programme
├── dags/
│   └── idn_economy_dag.py       # Daily Airflow ETL DAG
├── docker-compose.yml           # Primary local Airflow and PostgreSQL stack
├── airflow/
│   └── docker-compose.yaml      # Additional Apache Airflow Compose example
└── airflow_passwords.json        # Simple Auth Manager password configuration
```

## Security notes

- Never commit real database passwords or API keys.
- Replace example secrets in `.env` and keep `.env` outside source control.
- Review `airflow_passwords.json` before exposing Airflow beyond a local development environment.
- Use HTTPS and a secret management service for credentials in production.
