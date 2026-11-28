"""Airflow version of the same graph that pipeline/cli.py runs locally.

Drop this into an Airflow `dags/` folder with this repo on the PYTHONPATH.
Kept thin on purpose: all logic lives in the `pipeline` package so it can be
tested without an Airflow install.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from pipeline.cli import connect
from pipeline.config import load_settings
from pipeline.ingest import run_ingestion
from pipeline.quality import run_checks
from pipeline.state import StateStore
from pipeline.transform import build_gold, build_silver, export_gold


def _ctx():
    s = load_settings()
    return s, connect(s), StateStore(s.paths.state)


def ingest(**_):
    s, con, st = _ctx()
    run_ingestion(s.paths.landing, s.paths.bronze, st)


def silver(**_):
    s, con, st = _ctx()
    build_silver(con, s.paths.bronze, s.sql_dir, st)


def gold(**_):
    s, con, _ = _ctx()
    build_gold(con, s.sql_dir, s.sessionization.get("inactivity_minutes", 30))


def dq(run_id=None, **_):
    s, con, _ = _ctx()
    run_checks(con, s.quality_file, run_id or "airflow")


def export(**_):
    s, con, _ = _ctx()
    export_gold(con, s.paths.exports)


with DAG(
    dag_id="ecommerce_lakehouse",
    start_date=datetime(2026, 9, 1),
    schedule="30 2 * * *",  # after the nightly export lands
    catchup=False,
    max_active_runs=1,  # duckdb file is single-writer
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["lakehouse", "duckdb"],
) as dag:
    t_ingest = PythonOperator(task_id="ingest_bronze", python_callable=ingest)
    t_silver = PythonOperator(task_id="build_silver", python_callable=silver)
    t_gold = PythonOperator(task_id="build_gold", python_callable=gold)
    t_dq = PythonOperator(task_id="data_quality", python_callable=dq, retries=0)
    t_export = PythonOperator(task_id="export_gold", python_callable=export)

    t_ingest >> t_silver >> t_gold >> t_dq >> t_export
