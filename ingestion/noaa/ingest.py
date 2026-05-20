from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from loguru import logger

from ingestion.common import (
    RAW_DIR,
    add_ingestion_metadata,
    ensure_directory,
    load_dataframe_to_snowflake,
    load_environment,
    request_with_retry,
    utc_timestamp,
    validate_climate_dataframe,
)


SOURCE_NAME = "noaa"
TABLE_NAME = "RAW_NOAA"
URL = "https://www.ncei.noaa.gov/cdo-web/api/v2/data"
STATION_ID = "GHCND:USW00093193"


def _date_range() -> tuple[str, str]:
    end = date.today()
    start = end - timedelta(days=89)
    return start.isoformat(), end.isoformat()


def fetch_raw_json() -> dict:
    load_environment()
    token = os.getenv("NOAA_API_KEY")
    if not token:
        raise RuntimeError("Missing NOAA_API_KEY in .env")

    start, end = _date_range()
    params = {
        "datasetid": "GHCND",
        "stationid": STATION_ID,
        "datatypeid": ["TMAX", "TMIN", "PRCP", "AWND", "SNOW"],
        "startdate": start,
        "enddate": end,
        "units": "metric",
        "limit": 1000,
    }
    response = request_with_retry(URL, headers={"token": token}, params=params)
    return response.json()


def parse_raw_json(payload: dict) -> pd.DataFrame:
    records = payload.get("results", [])
    if not records:
        return pd.DataFrame(columns=["date", "temperature_max", "temperature_min", "precipitation", "wind_speed", "snow"])

    long_df = pd.DataFrame(records)
    long_df["date"] = pd.to_datetime(long_df["date"]).dt.date
    wide_df = (
        long_df.pivot_table(index="date", columns="datatype", values="value", aggfunc="mean")
        .reset_index()
        .rename_axis(None, axis=1)
    )
    wide_df = wide_df.rename(
        columns={
            "TMAX": "temperature_max",
            "TMIN": "temperature_min",
            "PRCP": "precipitation",
            "AWND": "wind_speed",
            "SNOW": "snow",
        }
    )
    # CDO returns metric units here, so no tenths conversion is needed.
    for column in ["temperature_max", "temperature_min", "precipitation", "snow"]:
        if column in wide_df.columns:
            wide_df[column] = pd.to_numeric(wide_df[column], errors="coerce")
    if "wind_speed" in wide_df.columns:
        wide_df["wind_speed"] = pd.to_numeric(wide_df["wind_speed"], errors="coerce")
    return wide_df


def save_raw_parquet(df: pd.DataFrame) -> Path:
    path = ensure_directory(RAW_DIR / SOURCE_NAME) / f"{SOURCE_NAME}_{utc_timestamp()}.parquet"
    df.to_parquet(path, index=False)
    logger.info("Saved NOAA parsed response as Parquet to {}", path)
    return path


def run(load_to_snowflake: bool = True) -> dict:
    logger.info("Starting NOAA ingestion.")
    payload = fetch_raw_json()
    parsed_df = parse_raw_json(payload)
    raw_path = save_raw_parquet(parsed_df)
    df = add_ingestion_metadata(parsed_df, SOURCE_NAME, raw_path)
    validate_climate_dataframe(
        df,
        source_name=SOURCE_NAME,
        required_columns=["date", "temperature_max", "temperature_min", "precipitation"],
        temp_columns=["temperature_max", "temperature_min"],
        precipitation_columns=["precipitation"],
    )
    loaded_rows = load_dataframe_to_snowflake(df, TABLE_NAME) if load_to_snowflake else 0
    logger.info("NOAA ingestion complete. parsed_rows={}, loaded_rows={}", len(df), loaded_rows)
    return {"source": SOURCE_NAME, "raw_file": str(raw_path), "parsed_rows": len(df), "loaded_rows": loaded_rows}


if __name__ == "__main__":
    run()
