from __future__ import annotations

from datetime import date, timedelta
from io import StringIO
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


SOURCE_NAME = "nasa_power"
TABLE_NAME = "RAW_NASA_POWER"
URL = "https://power.larc.nasa.gov/api/temporal/daily/point"


def _date_range() -> tuple[str, str]:
    end = date.today() - timedelta(days=1)
    start = end - timedelta(days=119)
    return start.strftime("%Y%m%d"), end.strftime("%Y%m%d")


def fetch_raw_csv() -> str:
    start, end = _date_range()
    params = {
        "parameters": "T2M,T2M_MAX,T2M_MIN,PRECTOTCORR,ALLSKY_SFC_SW_DWN,RH2M,WS2M",
        "community": "AG",
        "longitude": -119.4179,
        "latitude": 36.7783,
        "start": start,
        "end": end,
        "format": "CSV",
    }
    response = request_with_retry(URL, params=params)
    return response.text


def save_raw(csv_text: str) -> Path:
    path = ensure_directory(RAW_DIR / SOURCE_NAME) / f"{SOURCE_NAME}_{utc_timestamp()}.csv"
    path.write_text(csv_text, encoding="utf-8")
    logger.info("Saved NASA POWER CSV to {}", path)
    return path


def parse_raw_csv(csv_text: str) -> pd.DataFrame:
    lines = csv_text.splitlines()
    header_index = next(
        (
            idx
            for idx, line in enumerate(lines)
            if line.upper().startswith("YEAR,")
        ),
        None,
    )
    if header_index is None:
        raise ValueError("Could not find NASA POWER CSV data header row.")
    data_text = "\n".join(lines[header_index:])
    df = pd.read_csv(StringIO(data_text))
    df.columns = [column.strip().lower() for column in df.columns]
    if "doy" in df.columns:
        df["date"] = pd.to_datetime(df["year"].astype(str), format="%Y") + pd.to_timedelta(
            df["doy"] - 1, unit="D"
        )
    elif {"mo", "dy"}.issubset(df.columns):
        df["date"] = pd.to_datetime(
            df["year"].astype(str)
            + "-"
            + df["mo"].astype(str).str.zfill(2)
            + "-"
            + df["dy"].astype(str).str.zfill(2)
        )
    else:
        raise ValueError("NASA POWER CSV must contain YEAR and either DOY or MO/DY columns.")
    df["date"] = df["date"].dt.date
    df = df.rename(
        columns={
            "t2m": "temperature_avg",
            "t2m_max": "temperature_max",
            "t2m_min": "temperature_min",
            "prectotcorr": "precipitation",
            "allsky_sfc_sw_dwn": "solar_radiation",
            "rh2m": "relative_humidity",
            "ws2m": "wind_speed",
        }
    )
    df = df.replace(-999, pd.NA)
    df = df.dropna(subset=["temperature_max", "temperature_min", "precipitation"])
    df = df.sort_values("date").tail(90)
    return df[
        [
            "date",
            "temperature_avg",
            "temperature_max",
            "temperature_min",
            "precipitation",
            "solar_radiation",
            "relative_humidity",
            "wind_speed",
        ]
    ]


def run(load_to_snowflake: bool = True) -> dict:
    logger.info("Starting NASA POWER ingestion.")
    csv_text = fetch_raw_csv()
    raw_path = save_raw(csv_text)
    df = add_ingestion_metadata(parse_raw_csv(csv_text), SOURCE_NAME, raw_path)
    validate_climate_dataframe(
        df,
        source_name=SOURCE_NAME,
        required_columns=["date", "temperature_max", "temperature_min", "precipitation"],
        temp_columns=["temperature_avg", "temperature_max", "temperature_min"],
        precipitation_columns=["precipitation"],
    )
    loaded_rows = load_dataframe_to_snowflake(df, TABLE_NAME) if load_to_snowflake else 0
    logger.info("NASA POWER ingestion complete. parsed_rows={}, loaded_rows={}", len(df), loaded_rows)
    return {"source": SOURCE_NAME, "raw_file": str(raw_path), "parsed_rows": len(df), "loaded_rows": loaded_rows}


if __name__ == "__main__":
    run()
