from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


PROJECT_ROOT = Path(os.getenv("CLIMATE_PIPELINE_HOME", "/opt/airflow"))
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))


def _log_latest_validation(source_name: str) -> None:
    report_dir = PROJECT_ROOT / "data" / "validated"
    reports = sorted(report_dir.glob(f"{source_name}_*_validation.html"))
    if not reports:
        raise FileNotFoundError(f"No validation report found for {source_name}.")
    print(f"Latest {source_name} validation report: {reports[-1]}")


def _notify_complete() -> None:
    print("Climate data pipeline completed successfully. Check dbt logs and Snowflake MARTS.MART_CLIMATE_DAILY for row counts.")


default_args = {
    "owner": "climate-data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="climate_data_pipeline",
    description="Daily climate ingestion, validation, dbt transformation, and mart refresh.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["climate", "snowflake", "dbt", "great-expectations"],
) as dag:
    ingest_open_meteo = BashOperator(
        task_id="ingest_open_meteo",
        bash_command="cd $CLIMATE_PIPELINE_HOME && python -m ingestion.open_meteo.ingest",
    )

    ingest_nasa_power = BashOperator(
        task_id="ingest_nasa_power",
        bash_command="cd $CLIMATE_PIPELINE_HOME && python -m ingestion.nasa_power.ingest",
    )

    ingest_noaa = BashOperator(
        task_id="ingest_noaa",
        bash_command="cd $CLIMATE_PIPELINE_HOME && python -m ingestion.noaa.ingest",
    )

    validate_open_meteo = PythonOperator(
        task_id="validate_open_meteo",
        python_callable=_log_latest_validation,
        op_kwargs={"source_name": "open_meteo"},
    )

    validate_nasa_power = PythonOperator(
        task_id="validate_nasa_power",
        python_callable=_log_latest_validation,
        op_kwargs={"source_name": "nasa_power"},
    )

    validate_noaa = PythonOperator(
        task_id="validate_noaa",
        python_callable=_log_latest_validation,
        op_kwargs={"source_name": "noaa"},
    )

    run_dbt_staging = BashOperator(
        task_id="run_dbt_staging",
        bash_command="cd $CLIMATE_PIPELINE_HOME && dbt run --project-dir dbt_project --profiles-dir dbt_project --select staging",
    )

    run_dbt_intermediate = BashOperator(
        task_id="run_dbt_intermediate",
        bash_command="cd $CLIMATE_PIPELINE_HOME && dbt run --project-dir dbt_project --profiles-dir dbt_project --select intermediate",
    )

    run_dbt_marts = BashOperator(
        task_id="run_dbt_marts",
        bash_command="cd $CLIMATE_PIPELINE_HOME && dbt run --project-dir dbt_project --profiles-dir dbt_project --select marts && dbt test --project-dir dbt_project --profiles-dir dbt_project",
    )

    notify_complete = PythonOperator(
        task_id="notify_complete",
        python_callable=_notify_complete,
    )

    ingest_open_meteo >> validate_open_meteo
    ingest_nasa_power >> validate_nasa_power
    ingest_noaa >> validate_noaa
    [validate_open_meteo, validate_nasa_power, validate_noaa] >> run_dbt_staging
    run_dbt_staging >> run_dbt_intermediate >> run_dbt_marts >> notify_complete
