import os
import logging
from datetime import datetime, timedelta, timezone
import requests
import pandas as pd
from sqlalchemy import (
    create_engine, MetaData, Table, Column,
    Integer, Float, String, Date, DateTime, Text
)
from sqlalchemy.dialects.postgresql import insert

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)

PG_URI = os.getenv("PG_URI", "postgresql+psycopg2://postgres:postgres@localhost:5432/indonesia_economy")
BPS_API_KEY = os.getenv("BPS_API_KEY", "")
SECTORS_API_KEY = os.getenv("SECTORS_API_KEY", "")

# ==========================================
# 1. EXTRACTORS (ALL 4 SOURCES)
# ==========================================
def extract_world_bank(country: str = "IDN") -> pd.DataFrame:
    """1. World Bank API v2: Annual macroeconomic indicators."""
    indicators = {
        "NY.GDP.MKTP.KD.ZG": "gdp_growth_pct",
        "FP.CPI.TOTL.ZG": "inflation_cpi_pct",
        "SL.UEM.TOTL.ZS": "unemployment_pct",
    }
    rows = []
    for code, metric in indicators.items():
        url = f"https://worldbank.org{country}/indicator/{code}"
        resp = requests.get(url, params={"format": "json", "per_page": 25}, timeout=15)
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, list) and len(payload) > 1 and payload:
            for item in payload:
                rows.append({
                    "metric_name": metric,
                    "year": item.get("date"),
                    "value": item.get("value"),
                })
    return pd.DataFrame(rows)


def extract_bps_variable(var_id: int = 1, domain: str = "0000") -> pd.DataFrame:
    """2. BPS WebAPI v1: Official national/provincial dynamic table values."""
    if not BPS_API_KEY:
        logging.warning("BPS_API_KEY not set. Skipping BPS extraction.")
        return pd.DataFrame()

    url = f"https://bps.go.id{domain}/var/{var_id}/key/{BPS_API_KEY}/"
    resp = requests.get(url, timeout=20)
    resp.raise_for_status()
    data = resp.json()

    if data.get("status") != "OK" or "datacontent" not in data:
        logging.warning(f"BPS returned no datacontent for var={var_id}")
        return pd.DataFrame()

    # BPS encodes keys in datacontent as composite strings: <vervar><var><turvar><tahun><turtahun>
    rows = []
    for composite_key, val in data["datacontent"].items():
        rows.append({
            "domain_code": domain,
            "var_id": var_id,
            "composite_key": str(composite_key),
            "value": val,
        })
    return pd.DataFrame(rows)


def extract_satu_data(query: str = "ekonomi", rows_limit: int = 25) -> pd.DataFrame:
    """3. Portal Satu Data Indonesia (CKAN API): Ministerial open dataset catalog."""
    url = "https://data.go.id"
    resp = requests.get(url, params={"q": query, "rows": rows_limit}, timeout=15)
    resp.raise_for_status()
    results = resp.json().get("result", {}).get("results", [])

    records = []
    for pkg in results:
        org = pkg.get("organization") or {}
        records.append({
            "dataset_id": pkg.get("id"),
            "slug": pkg.get("name"),
            "title": pkg.get("title"),
            "organization": org.get("title"),
            "metadata_modified": pkg.get("metadata_modified"),
            "resource_count": len(pkg.get("resources", [])),
        })
    return pd.DataFrame(records)


def extract_sectors_idx(tickers: list = None, days_back: int = 30) -> pd.DataFrame:
    """4. Sectors Financial API v2: Daily IDX stock prices, volume & market cap."""
    if not SECTORS_API_KEY:
        logging.warning("SECTORS_API_KEY not set. Skipping Sectors IDX extraction.")
        return pd.DataFrame()

    tickers = tickers or ["BBCA", "BBRI", "BMRI", "TLKM", "ASII"]
    end_dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    start_dt = (datetime.now(timezone.utc) - timedelta(days=days_back)).strftime("%Y-%m-%d")
    headers = {"Authorization": SECTORS_API_KEY}

    all_rows = []
    for symbol in tickers:
        url = f"https://api.sectors.app/v2/daily/{symbol}/"
        resp = requests.get(url, params={"start": start_dt, "end": end_dt}, headers=headers, timeout=15)
        resp.raise_for_status()
        for row in resp.json():
            row["symbol"] = symbol
            all_rows.append(row)

    return pd.DataFrame(all_rows)


# ==========================================
# 2. TRANSFORMERS & DATA CLEANING
# ==========================================
def clean_world_bank(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df["year"] = pd.to_numeric(df["year"], errors="coerce")
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["year", "value"]).drop_duplicates(subset=["year", "metric_name"], keep="last")
    df["year"] = df["year"].astype(int)

    wide = df.pivot(index="year", columns="metric_name", values="value").reset_index()
    for col in ["gdp_growth_pct", "inflation_cpi_pct", "unemployment_pct"]:
        wide[col] = wide[col].round(4) if col in wide.columns else None

    wide["country_code"] = "IDN"
    wide["updated_at"] = datetime.now(timezone.utc)
    return wide.where(pd.notnull(wide), None)


def clean_bps(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    df = df.dropna(subset=["composite_key", "value"])
    df = df.drop_duplicates(subset=["domain_code", "var_id", "composite_key"], keep="last")
    df["updated_at"] = datetime.now(timezone.utc)
    return df.where(pd.notnull(df), None)


def clean_satu_data(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df = df.dropna(subset=["dataset_id", "title"])
    df["title"] = df["title"].astype(str).str.strip()
    df["organization"] = df["organization"].fillna("Unknown Ministry").astype(str).str.strip()
    df["metadata_modified"] = pd.to_datetime(df["metadata_modified"], errors="coerce", utc=True)
    df = df.drop_duplicates(subset=["dataset_id"], keep="last")
    df["updated_at"] = datetime.now(timezone.utc)
    return df.where(pd.notnull(df), None)


def clean_sectors(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df["trade_date"] = pd.to_datetime(df["date"], errors="coerce").dt.date
    for col in ["open", "high", "low", "close", "volume", "market_cap"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
        else:
            df[col] = None

    df = df.dropna(subset=["symbol", "trade_date", "close"])
    df = df[df["close"] > 0]
    df = df.drop_duplicates(subset=["symbol", "trade_date"], keep="last")

    cols = ["symbol", "trade_date", "open", "high", "low", "close", "volume", "market_cap"]
    df = df[cols].copy()
    df["updated_at"] = datetime.now(timezone.utc)
    return df.where(pd.notnull(df), None)


# ==========================================
# 3. POSTGRESQL SCHEMA & UPSERT LOADER
# ==========================================
def build_tables(metadata: MetaData) -> dict:
    return {
        "wb": Table(
            "wb_macro_annual", metadata,
            Column("country_code", String(3), primary_key=True),
            Column("year", Integer, primary_key=True),
            Column("gdp_growth_pct", Float),
            Column("inflation_cpi_pct", Float),
            Column("unemployment_pct", Float),
            Column("updated_at", DateTime(timezone=True), nullable=False),
        ),
        "bps": Table(
            "bps_stats_raw", metadata,
            Column("domain_code", String(10), primary_key=True),
            Column("var_id", Integer, primary_key=True),
            Column("composite_key", String(64), primary_key=True),
            Column("value", Float),
            Column("updated_at", DateTime(timezone=True), nullable=False),
        ),
        "sdi": Table(
            "satudata_catalog", metadata,
            Column("dataset_id", String(100), primary_key=True),
            Column("slug", String(255)),
            Column("title", Text, nullable=False),
            Column("organization", String(255)),
            Column("metadata_modified", DateTime(timezone=True)),
            Column("resource_count", Integer),
            Column("updated_at", DateTime(timezone=True), nullable=False),
        ),
        "sectors": Table(
            "idx_equities_daily", metadata,
            Column("symbol", String(10), primary_key=True),
            Column("trade_date", Date, primary_key=True),
            Column("open", Float),
            Column("high", Float),
            Column("low", Float),
            Column("close", Float, nullable=False),
            Column("volume", Float),
            Column("market_cap", Float),
            Column("updated_at", DateTime(timezone=True), nullable=False),
        ),
    }


def upsert_table(engine, table: Table, df: pd.DataFrame, pk_cols: list):
    if df.empty:
        logging.info(f"[{table.name}] No records to upsert.")
        return

    records = df.to_dict(orient="records")
    stmt = insert(table).values(records)
    update_cols = {c.name: stmt.excluded[c.name] for c in table.columns if c.name not in pk_cols}
    upsert_stmt = stmt.on_conflict_do_update(index_elements=pk_cols, set_=update_cols)

    with engine.begin() as conn:
        conn.execute(upsert_stmt)
    logging.info(f"[{table.name}] Upserted {len(records)} clean rows.")


# ==========================================
# ORCHESTRATOR
# ==========================================
def run_unified_etl():
    engine = create_engine(PG_URI)
    metadata = MetaData()
    tables = build_tables(metadata)
    metadata.create_all(engine)

    # 1. World Bank
    df_wb = clean_world_bank(extract_world_bank("IDN"))
