from __future__ import annotations

import json
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from loguru import logger

from ingestion.common import (
    RAW_DIR,
    add_ingestion_metadata,
    ensure_directory,
    load_dataframe_to_snowflake,
    request_with_retry,
    utc_timestamp,
    validate_climate_dataframe,
)


SOURCE_NAME = "open_meteo"
TABLE_NAME = "RAW_OPEN_METEO"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_URL = "https://api.open-meteo.com/v1/forecast"


def _date_range() -> tuple[str, str]:
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=89)
    return start.isoformat(), end.isoformat()


def fetch_raw() -> dict:
    start_date, end_date = _date_range()
    archive_params = {
        "latitude": 36.7783,
        "longitude": -119.4179,
        "start_date": start_date,
        "end_date": end_date,
        "daily": ",".join(
            [
                "temperature_2m_max",
                "temperature_2m_min",
                "precipitation_sum",
                "et0_fao_evapotranspiration",
                "shortwave_radiation_sum",
            ]
        ),
        "timezone": "America/Los_Angeles",
    }
    forecast_params = {
        "latitude": 36.7783,
        "longitude": -119.4179,
        "hourly": ",".join(
            [
                "soil_moisture_0_to_1cm",
                "soil_moisture_1_to_3cm",
                "soil_moisture_3_to_9cm",
            ]
        ),
        "past_days": 90,
        "forecast_days": 1,
        "timezone": "America/Los_Angeles",
    }
    archive_response = request_with_retry(ARCHIVE_URL, params=archive_params)
    forecast_response = request_with_retry(FORECAST_URL, params=forecast_params)
    archive_payload = archive_response.json()
    forecast_payload = forecast_response.json()
    return {
        "source_strategy": "archive_daily_plus_forecast_hourly_soil_moisture",
        "daily": archive_payload.get("daily", {}),
        "daily_units": archive_payload.get("daily_units", {}),
        "hourly": forecast_payload.get("hourly", {}),
        "hourly_units": forecast_payload.get("hourly_units", {}),
    }


def save_raw(payload: dict) -> Path:
    path = ensure_directory(RAW_DIR / SOURCE_NAME) / f"{SOURCE_NAME}_{utc_timestamp()}.json"
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    logger.info("Saved Open-Meteo JSON to {}", path)
    return path


def parse_raw(payload: dict) -> pd.DataFrame:
    daily = payload.get("daily", {})
    df = pd.DataFrame(daily)
    if "time" in df.columns:
        df = df.rename(columns={"time": "date"})
    df["date"] = pd.to_datetime(df["date"]).dt.date
    hourly = payload.get("hourly", {})
    if hourly:
        hourly_df = pd.DataFrame(hourly)
        soil_layers = [
            "soil_moisture_0_to_1cm",
            "soil_moisture_1_to_3cm",
            "soil_moisture_3_to_9cm",
        ]
        if {"time", *soil_layers}.issubset(hourly_df.columns):
            hourly_df["date"] = pd.to_datetime(hourly_df["time"]).dt.date
            # Approximate 0-7 cm soil moisture from supported Open-Meteo layers.
            hourly_df["soil_moisture_0_to_7cm"] = (
                hourly_df["soil_moisture_0_to_1cm"] * 1
                + hourly_df["soil_moisture_1_to_3cm"] * 2
                + hourly_df["soil_moisture_3_to_9cm"] * 4
            ) / 7
            soil_daily = (
                hourly_df.groupby("date", as_index=False)["soil_moisture_0_to_7cm"]
                .mean()
            )
            df = df.merge(soil_daily, on="date", how="left")
    return df


def run(load_to_snowflake: bool = True) -> dict:
    logger.info("Starting Open-Meteo ingestion.")
    payload = fetch_raw()
    raw_path = save_raw(payload)
    df = add_ingestion_metadata(parse_raw(payload), SOURCE_NAME, raw_path)
    validate_climate_dataframe(
        df,
        source_name=SOURCE_NAME,
        required_columns=[
            "date",
            "temperature_2m_max",
            "temperature_2m_min",
            "precipitation_sum",
        ],
        temp_columns=["temperature_2m_max", "temperature_2m_min"],
        precipitation_columns=["precipitation_sum"],
    )
    loaded_rows = load_dataframe_to_snowflake(df, TABLE_NAME) if load_to_snowflake else 0
    logger.info("Open-Meteo ingestion complete. parsed_rows={}, loaded_rows={}", len(df), loaded_rows)
    return {"source": SOURCE_NAME, "raw_file": str(raw_path), "parsed_rows": len(df), "loaded_rows": loaded_rows}


if __name__ == "__main__":
    run()
