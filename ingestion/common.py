from __future__ import annotations

import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import snowflake.connector
from dotenv import load_dotenv
from loguru import logger
from snowflake.connector.pandas_tools import write_pandas


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
VALIDATED_DIR = PROJECT_ROOT / "data" / "validated"


def load_environment() -> None:
    load_dotenv(PROJECT_ROOT / ".env")


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def ensure_directory(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def request_with_retry(
    url: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
    timeout: int = 60,
    max_attempts: int = 4,
) -> requests.Response:
    for attempt in range(1, max_attempts + 1):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=timeout)
            if response.status_code in {429, 500, 502, 503, 504}:
                raise requests.HTTPError(
                    f"retryable status {response.status_code}", response=response
                )
            response.raise_for_status()
            return response
        except Exception as exc:
            if attempt == max_attempts:
                logger.exception("API request failed after {} attempts: {}", attempt, url)
                raise
            sleep_seconds = 2 ** attempt
            logger.warning(
                "API request attempt {}/{} failed: {}. Retrying in {}s.",
                attempt,
                max_attempts,
                exc,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)

    raise RuntimeError("unreachable retry state")


def get_snowflake_connection():
    load_environment()
    required = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_DATABASE",
        "SNOWFLAKE_WAREHOUSE",
    ]
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise RuntimeError(f"Missing Snowflake environment variables: {', '.join(missing)}")

    connection_args = {
        "account": os.environ["SNOWFLAKE_ACCOUNT"],
        "user": os.environ["SNOWFLAKE_USER"],
        "password": os.environ["SNOWFLAKE_PASSWORD"],
        "warehouse": os.environ["SNOWFLAKE_WAREHOUSE"],
        "database": os.getenv("SNOWFLAKE_DATABASE", "CLIMATE_DB"),
        "schema": os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
    }
    if os.getenv("SNOWFLAKE_ROLE"):
        connection_args["role"] = os.environ["SNOWFLAKE_ROLE"]
    return snowflake.connector.connect(**connection_args)


def initialize_snowflake(conn) -> None:
    database = os.getenv("SNOWFLAKE_DATABASE", "CLIMATE_DB")
    warehouse = os.environ["SNOWFLAKE_WAREHOUSE"]
    with conn.cursor() as cur:
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
        cur.execute(f"USE DATABASE {database}")
        cur.execute(f"USE WAREHOUSE {warehouse}")
        for schema in ["RAW", "STAGING", "INTERMEDIATE", "MARTS"]:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")


def add_ingestion_metadata(df: pd.DataFrame, source: str, raw_file_path: Path) -> pd.DataFrame:
    enriched = df.reset_index(drop=True).copy()
    enriched["source"] = source
    enriched["raw_file_name"] = raw_file_path.name
    enriched["ingested_at_utc"] = datetime.now(timezone.utc).replace(tzinfo=None)
    return enriched


def _to_snowflake_param(value: Any) -> Any:
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    return value


def load_dataframe_to_snowflake(df: pd.DataFrame, table_name: str) -> int:
    if df.empty:
        raise ValueError(f"No rows to load into {table_name}.")

    conn = get_snowflake_connection()
    try:
        initialize_snowflake(conn)
        load_df = df.reset_index(drop=True).copy()
        with conn.cursor() as cur:
            cur.execute(
                """
                select column_name
                from information_schema.columns
                where table_schema = 'RAW'
                  and table_name = %s
                order by ordinal_position
                """,
                (table_name.upper(),),
            )
            existing_columns = [row[0] for row in cur.fetchall()]
        if existing_columns:
            df_column_lookup = {column.upper(): column for column in load_df.columns}
            ordered_columns = [
                df_column_lookup[column]
                for column in existing_columns
                if column in df_column_lookup
            ]
            load_df = load_df[ordered_columns]
        try:
            success, _, rows, _ = write_pandas(
                conn,
                load_df,
                table_name=table_name.upper(),
                database=os.getenv("SNOWFLAKE_DATABASE", "CLIMATE_DB"),
                schema="RAW",
                auto_create_table=True,
                overwrite=False,
                quote_identifiers=False,
            )
            if not success:
                raise RuntimeError(f"Snowflake write_pandas reported failure for {table_name}.")
            logger.info("Loaded {} rows into RAW.{}.", rows, table_name.upper())
            return rows
        except Exception as exc:
            if not existing_columns:
                raise
            logger.warning(
                "write_pandas failed for RAW.{} ({}). Falling back to explicit column insert.",
                table_name.upper(),
                exc,
            )
            insert_columns = [column.upper() for column in load_df.columns]
            placeholders = ", ".join(["%s"] * len(insert_columns))
            column_sql = ", ".join(insert_columns)
            insert_sql = f"INSERT INTO RAW.{table_name.upper()} ({column_sql}) VALUES ({placeholders})"
            records = [
                tuple(_to_snowflake_param(value) for value in row)
                for row in load_df.astype(object).itertuples(index=False, name=None)
            ]
            with conn.cursor() as cur:
                cur.executemany(insert_sql, records)
            rows = len(load_df)
            logger.info("Loaded {} rows into RAW.{} via explicit insert.", rows, table_name.upper())
            return rows
    finally:
        conn.close()


def write_validation_report(source_name: str, checks: list[dict[str, Any]]) -> Path:
    ensure_directory(VALIDATED_DIR)
    status = "PASS" if all(check["success"] for check in checks) else "FAIL"
    rows = "\n".join(
        "<tr>"
        f"<td>{check['expectation']}</td>"
        f"<td>{'PASS' if check['success'] else 'FAIL'}</td>"
        f"<td>{check.get('details', '')}</td>"
        "</tr>"
        for check in checks
    )
    html = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>{source_name} validation report</title>
  <style>
    body {{ font-family: Arial, sans-serif; margin: 32px; color: #14213d; }}
    table {{ border-collapse: collapse; width: 100%; }}
    th, td {{ border: 1px solid #d8dee9; padding: 8px; text-align: left; }}
    th {{ background: #edf6f9; }}
    .status {{ font-size: 22px; font-weight: 700; }}
  </style>
</head>
<body>
  <h1>{source_name} Great Expectations Validation</h1>
  <p class="status">Overall status: {status}</p>
  <p>Generated at {datetime.now(timezone.utc).isoformat()}</p>
  <table>
    <thead><tr><th>Expectation</th><th>Status</th><th>Details</th></tr></thead>
    <tbody>{rows}</tbody>
  </table>
</body>
</html>
"""
    report_path = VALIDATED_DIR / f"{source_name}_{utc_timestamp()}_validation.html"
    report_path.write_text(html, encoding="utf-8")
    logger.info("Validation report written to {}", report_path)
    return report_path


def validate_climate_dataframe(
    df: pd.DataFrame,
    *,
    source_name: str,
    required_columns: list[str],
    temp_columns: list[str],
    precipitation_columns: list[str],
) -> Path:
    checks: list[dict[str, Any]] = []
    checks.append(
        {
            "expectation": "expect_table_row_count_to_be_between",
            "success": len(df) > 0,
            "details": f"row_count={len(df)}",
        }
    )
    missing = [column for column in required_columns if column not in df.columns]
    checks.append(
        {
            "expectation": "expect_columns_to_exist",
            "success": not missing,
            "details": f"missing={missing}",
        }
    )
    if "date" in df.columns:
        null_dates = int(df["date"].isna().sum())
        checks.append(
            {
                "expectation": "expect_column_values_to_not_be_null(date)",
                "success": null_dates == 0,
                "details": f"null_dates={null_dates}",
            }
        )
    for column in temp_columns:
        if column in df.columns:
            series = pd.to_numeric(df[column], errors="coerce").dropna()
            checks.append(
                {
                    "expectation": f"expect_column_values_to_be_between({column}, -20, 60)",
                    "success": series.between(-20, 60).all(),
                    "details": f"min={series.min() if not series.empty else 'NA'}, max={series.max() if not series.empty else 'NA'}",
                }
            )
    for column in precipitation_columns:
        if column in df.columns:
            series = pd.to_numeric(df[column], errors="coerce").dropna()
            checks.append(
                {
                    "expectation": f"expect_column_values_to_be_between({column}, 0, None)",
                    "success": (series >= 0).all(),
                    "details": f"min={series.min() if not series.empty else 'NA'}",
                }
            )

    report_path = write_validation_report(source_name, checks)
    failed = [check for check in checks if not check["success"]]
    if failed:
        raise ValueError(f"{source_name} validation failed: {failed}")
    return report_path
