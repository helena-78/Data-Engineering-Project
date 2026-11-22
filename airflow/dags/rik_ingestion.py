"""Download RIK files, load ClickHouse bronze, and refresh dbt models."""

from __future__ import annotations

import os
import re
import sys
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
SCRIPTS_DIR = Path(os.environ.get("SCRIPTS_DIR", "/opt/airflow/scripts"))


def add_scripts_to_path() -> None:
    scripts_path = str(SCRIPTS_DIR)
    if scripts_path not in sys.path:
        sys.path.insert(0, scripts_path)


def download_rik_files() -> list[str]:
    """Download the configured RIK files and return their container paths."""
    add_scripts_to_path()
    from make_bronze_sample import fetch_zip

    version = os.environ.get("RIK_FILE_VERSION", "").strip()
    if not re.fullmatch(r"[0-9]{8}", version):
        raise ValueError("Set RIK_FILE_VERSION to the eight-digit RIK file version (DDMMYYYY).")

    year_values = [
        value.strip() for value in os.environ.get("RIK_YEARS", "").split(",")
    ]
    if any(not re.fullmatch(r"[0-9]{4}", value) for value in year_values):
        raise ValueError("Set RIK_YEARS to comma-separated years, for example 2024,2025.")
    years = sorted({int(value) for value in year_values})

    raw_dir = DATA_DIR / "raw"
    version_dir = raw_dir / version
    sources = [
        ("report_general", None),
        *(("report_elements", year) for year in years),
        ("report_emtak_revenue", None),
    ]

    paths = [
        fetch_zip(
            key=key,
            version=version,
            year=year,
            suffixes={"report_general": "_0"} if key == "report_general" else {},
            cache_dir=version_dir,
            local_only=False,
        )
        for key, year in sources
    ]

    # The daily company snapshot keeps the same name, so refresh its cache.
    company_dir = raw_dir / "company_basic"
    from bronze_schema import BRONZE_TABLES

    company_filename = Path(BRONZE_TABLES["company_basic"].real_zip).name
    (company_dir / company_filename).unlink(missing_ok=True)
    paths.append(
        fetch_zip(
            key="company_basic",
            version=version,
            year=None,
            suffixes={},
            cache_dir=company_dir,
            local_only=False,
        )
    )
    return [str(path) for path in paths]


def load_rik_bronze(paths: list[str]) -> list[dict]:
    """Replace the target partitions and return per-file stats via XCom."""
    add_scripts_to_path()
    from load_bronze import get_client, load_file

    client = get_client()
    try:
        version = os.environ["RIK_FILE_VERSION"].strip()
        return [load_file(client, Path(path), file_version=version) for path in paths]
    finally:
        client.close()


def dq_check_bronze(upstream_task_ids: list[str], **context) -> list:
    """Check bronze using the current run's loader stats."""
    add_scripts_to_path()
    from dq_bronze import run_dq_task

    return run_dq_task(upstream_task_ids=upstream_task_ids, **context)


with DAG(
    dag_id="rik_ingestion",
    description="Load full RIK files into bronze, check data quality, and refresh gold",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "olena"},
    tags=["rik", "bronze", "ingestion"],
) as dag:
    download = PythonOperator(
        task_id="download_rik_files",
        python_callable=download_rik_files,
    )

    load = PythonOperator(
        task_id="load_rik_bronze",
        python_callable=load_rik_bronze,
        op_kwargs={"paths": download.output},
    )

    dq = PythonOperator(
        task_id="dq_check_bronze",
        python_callable=dq_check_bronze,
        op_kwargs={"upstream_task_ids": [load.task_id]},
        retries=0,
    )

    trigger = TriggerDagRunOperator(
        task_id="trigger_dbt_refresh_gold",
        trigger_dag_id="dbt_refresh_gold",
        conf={"full_refresh": False},
        wait_for_completion=True,
        poke_interval=30,
    )

    download >> load >> dq >> trigger