"""Daily dbt pipeline for the shop warehouse: build the models, then test them.

Point Airflow at this folder:
    export AIRFLOW__CORE__DAGS_FOLDER=~/projets/data-engineer-agent/airflow/dags
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

DBT_PROJECT_DIR = os.environ.get(
    "DBT_PROJECT_DIR", str(Path(__file__).resolve().parents[2] / "dbt_project")
)
DBT_BIN = os.environ.get("DBT_BIN", "dbt")
DBT_FLAGS = f"--project-dir {DBT_PROJECT_DIR} --profiles-dir {DBT_PROJECT_DIR} --no-use-colors"

with DAG(
    dag_id="dbt_shop_pipeline",
    description="Build and test the shop dbt models",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["dbt", "shop"],
) as dag:
    dbt_run = BashOperator(task_id="dbt_run", bash_command=f"{DBT_BIN} run {DBT_FLAGS}")
    dbt_test = BashOperator(task_id="dbt_test", bash_command=f"{DBT_BIN} test {DBT_FLAGS}")

    dbt_run >> dbt_test
