"""
Daily NBA pipeline: ESPN API -> Snowflake RAW -> dbt models -> dbt tests.

Runs every morning at 4am Chicago time, after the last West Coast games are final.
Each run re-pulls the run date plus the 2 days before it, so late finals and
postponed games get corrected (the load is a MERGE, so re-runs are safe).

Setup and run instructions: README.md, step 8 (AIRFLOW_HOME, DAGS_FOLDER, `airflow standalone`).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator

# Repo root = two levels up from this file (airflow/dags/ -> repo). Override with NBA_PIPELINE_HOME.
PROJECT_DIR = Path(os.getenv("NBA_PIPELINE_HOME", Path(__file__).resolve().parents[2]))
DBT_DIR = PROJECT_DIR / "nba_dbt"

# Load Snowflake credentials from the repo's .env into each task's shell.
LOAD_ENV = f'set -a && source "{PROJECT_DIR}/.env" && set +a'

# Every task runs inside the project's uv environment (pyproject.toml + uv.lock),
# so Airflow's own environment never needs dbt or the Snowflake connector.
# Override UV_BIN if Airflow can't find uv on its PATH (e.g. /opt/homebrew/bin/uv).
UV_RUN = f'{os.getenv("UV_BIN", "uv")} run --project "{PROJECT_DIR}"'

default_args = {
    "owner": "linda",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="nba_daily_pipeline",
    description="ESPN NBA scoreboard -> Snowflake -> dbt",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="0 10 * * *",  # 10:00 UTC = 4am Chicago in winter (CST), 5am in summer (CDT)
    catchup=False,
    max_active_runs=1,
    tags=["nba", "espn", "snowflake", "dbt"],
) as dag:

    extract_load = BashOperator(
        task_id="extract_load_espn_to_snowflake",
        bash_command=(
            f'{LOAD_ENV} && cd "{PROJECT_DIR}" && '
            f"{UV_RUN} python extract/espn_nba_extract.py --end-date {{{{ ds }}}} --lookback-days 2"
        ),
    )

    source_freshness = BashOperator(
        task_id="dbt_source_freshness",
        bash_command=f'{LOAD_ENV} && cd "{DBT_DIR}" && {UV_RUN} dbt source freshness --profiles-dir .',
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f'{LOAD_ENV} && cd "{DBT_DIR}" && {UV_RUN} dbt run --profiles-dir .',
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f'{LOAD_ENV} && cd "{DBT_DIR}" && {UV_RUN} dbt test --profiles-dir .',
    )

    extract_load >> source_freshness >> dbt_run >> dbt_test
