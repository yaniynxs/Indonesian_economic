import os
import logging
from datetime import datetime, timedelta, timezone

import pandas as pd
import requests

from sqlalchemy import (
    Column,
    DateTime,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
)

from sqlalchemy.dialects.postgresql import insert

from airflow import DAG
#from airflow.operators.python import PythonOperator

from airflow.providers.standard.operators.python import PythonOperator



# ==========================================================
# CONFIGURATION
# ==========================================================

PG_URI = os.getenv("TARGET_PG_URI")

logging.basicConfig(level=logging.INFO)

# ==========================================================
# DATABASE METADATA
# ==========================================================

metadata = MetaData()

wb_table = Table(
    "wb_macro_annual",
    metadata,
    Column("country_code", String(5), primary_key=True),
    Column("year", Integer, primary_key=True),
    Column("gdp_growth_pct", Float),
    Column("inflation_cpi_pct", Float),
    Column("unemployment_pct", Float),
    Column("updated_at", DateTime(timezone=True)),
)



asean_table = Table(
    "asean_macroeconomic",
    metadata,
    Column("country_code", String(5), primary_key=True),
    Column("country_name", String(100)),
    Column("year", Integer, primary_key=True),

    Column("gdp_growth_imf", Float),
    Column("inflation_imf", Float),

    Column("gdp_growth_adb", Float),
    Column("inflation_adb", Float),

    Column("source", String(50)),
    Column("updated_at", DateTime(timezone=True)),
)

ASEAN_COUNTRIES = {
    "IDN": "Indonesia",
    "MYS": "Malaysia",
    "SGP": "Singapore",
    "THA": "Thailand",
    "PHL": "Philippines",
    "VNM": "Vietnam",
    "KHM": "Cambodia",
    "LAO": "Lao PDR",
    "MMR": "Myanmar",
    "BRN": "Brunei Darussalam",
}



# ==========================================================
# DATABASE HELPERS
# ==========================================================

def get_engine():
    if not PG_URI:
        raise ValueError(
            "TARGET_PG_URI environment variable not set"
        )

    return create_engine(PG_URI)


def upsert_dataframe(df, table, primary_keys):

    if df.empty:
        logging.info(
            f"{table.name}: no data to load"
        )
        return

    engine = get_engine()

    metadata.create_all(engine)

    records = df.to_dict(orient="records")

    stmt = insert(table).values(records)

    update_columns = {
        c.name: stmt.excluded[c.name]
        for c in table.columns
        if c.name not in primary_keys
    }

    stmt = stmt.on_conflict_do_update(
        index_elements=primary_keys,
        set_=update_columns,
    )

    with engine.begin() as conn:
        conn.execute(stmt)

    logging.info(
        f"{table.name}: upserted {len(records)} rows"
    )

# ==========================================================
# WORLD BANK TASK
# ==========================================================

def task_world_bank():

    indicators = {
        "NY.GDP.MKTP.KD.ZG": "gdp_growth_pct",
        "FP.CPI.TOTL.ZG": "inflation_cpi_pct",
        "SL.UEM.TOTL.ZS": "unemployment_pct",
    }

    rows = []

    for indicator_code, metric_name in indicators.items():

        url = (
            "https://api.worldbank.org/v2/"
            f"country/IDN/indicator/{indicator_code}"
        )

        response = requests.get(
            url,
            params={
                "format": "json",
                "per_page": 30,
            },
            timeout=30,
        )

        response.raise_for_status()

        payload = response.json()

        if isinstance(payload, list) and len(payload) > 1:

            for item in payload[1]:

                value = item.get("value")

                if value is None:
                    continue

                rows.append(
                    {
                        "metric_name": metric_name,
                        "year": item.get("date"),
                        "value": value,
                    }
                )

    df = pd.DataFrame(rows)

    if df.empty:
        logging.warning(
            "No World Bank data returned"
        )
        return

    df["year"] = pd.to_numeric(
        df["year"],
        errors="coerce",
    )

    df["value"] = pd.to_numeric(
        df["value"],
        errors="coerce",
    )

    df = df.dropna(
        subset=["year", "value"]
    )

    df["year"] = df["year"].astype(int)

    df = (
        df.pivot(
            index="year",
            columns="metric_name",
            values="value",
        )
        .reset_index()
    )

    df["country_code"] = "IDN"

    df["updated_at"] = datetime.now(
        timezone.utc
    )

    upsert_dataframe(
        df,
        wb_table,
        ["country_code", "year"],
    )

# ==========================================================
# ASEAN TASK
# ==========================================================

def task_asean_macro():

    rows = []

    for country_code, country_name in ASEAN_COUNTRIES.items():

        try:
            gdp_url = (
                "https://api.worldbank.org/v2/"
                f"country/{country_code}/indicator/NY.GDP.MKTP.KD.ZG"
            )

            inflation_url = (
                "https://api.worldbank.org/v2/"
                f"country/{country_code}/indicator/FP.CPI.TOTL.ZG"
            )

            gdp_resp = requests.get(
                gdp_url,
                params={
                    "format": "json",
                    "per_page": 10,
                },
                timeout=30,
            )

            inflation_resp = requests.get(
                inflation_url,
                params={
                    "format": "json",
                    "per_page": 10,
                },
                timeout=30,
            )

            gdp_resp.raise_for_status()
            inflation_resp.raise_for_status()

            gdp_payload = gdp_resp.json()
            inf_payload = inflation_resp.json()

            gdp_map = {}
            inf_map = {}

            if len(gdp_payload) > 1:
                for row in gdp_payload[1]:
                    if row.get("value") is not None:
                        gdp_map[int(row["date"])] = row["value"]

            if len(inf_payload) > 1:
                for row in inf_payload[1]:
                    if row.get("value") is not None:
                        inf_map[int(row["date"])] = row["value"]

            years = sorted(
                set(gdp_map.keys()) |
                set(inf_map.keys())
            )

            for year in years:

                rows.append(
                    {
                        "country_code": country_code,
                        "country_name": country_name,
                        "year": year,

                        "gdp_growth_imf": gdp_map.get(year),
                        "inflation_imf": inf_map.get(year),

                        "gdp_growth_adb": None,
                        "inflation_adb": None,

                        "source": "IMF_ADB",
                        "updated_at": datetime.now(
                            timezone.utc
                        ),
                    }
                )

        except Exception as e:
            logging.exception(
                f"Failed country {country_code}: {e}"
            )

    df = pd.DataFrame(rows)

    if df.empty:
        raise ValueError(
            "No ASEAN macro data found"
        )

    upsert_dataframe(
        df,
        asean_table,
        ["country_code", "year"],
    )


# ==========================================================
# DAG DEFINITION
# ==========================================================

default_args = {
    "owner": "safri",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="indonesia_economic_etl",
    default_args=default_args,
    description="Indonesia Economic ETL",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=[
        "indonesia",
        "economy",
        "etl",
    ],
) as dag:

    world_bank_task = PythonOperator(
        task_id="etl_world_bank",
        python_callable=task_world_bank,
    )
    
    asean_macro_task = PythonOperator(
        task_id="etl_asean_macro",
        python_callable=task_asean_macro,
    )

    world_bank_task >> asean_macro_task