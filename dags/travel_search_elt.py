"""Airflow DAG: hourly ELT for app search events.

    load_events ─► load_users ─► load_hotels ─► source_freshness ─► dbt_build ─► governance_check ─► reverse_etl_sync

The loads run one after another because DuckDB allows a single writer (on Snowflake they could run in parallel).
Nothing downstream runs if a load, a dbt test or a governance rule fails.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:  # Airflow 3
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.operators.python import PythonOperator

from elt import pipeline

default_args = {"owner": "data-platform", "retries": 2, "retry_delay": timedelta(minutes=5)}

with DAG(
    dag_id="travel_search_elt",
    description="Load app events, users and hotels; build and test dbt models; check governance; sync audience",
    schedule="@hourly",
    start_date=datetime(2026, 11, 21),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["elt", "dbt"],
) as dag:
    load_events = PythonOperator(task_id="load_events", python_callable=pipeline.step_load_events)
    load_users = PythonOperator(task_id="load_users", python_callable=pipeline.step_load_users)
    load_hotels = PythonOperator(task_id="load_hotels", python_callable=pipeline.step_load_hotels)
    freshness = PythonOperator(task_id="source_freshness", python_callable=pipeline.step_freshness)
    dbt_build = PythonOperator(task_id="dbt_build", python_callable=pipeline.step_dbt_build)
    governance_check = PythonOperator(task_id="governance_check", python_callable=pipeline.step_governance,
                                      retries=0)
    reverse_etl_sync = PythonOperator(task_id="reverse_etl_sync", python_callable=pipeline.step_reverse_etl)

    load_events >> load_users >> load_hotels >> freshness >> dbt_build >> governance_check >> reverse_etl_sync
