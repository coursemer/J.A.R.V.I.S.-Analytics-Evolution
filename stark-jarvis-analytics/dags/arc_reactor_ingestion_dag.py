"""
DAG : arc_reactor_ingestion_dag.py
Planifie l'exécution horaire du script d'ingestion PySpark (scripts/ingest_arc_reactor_data.py).
"""
from __future__ import annotations
import os
from datetime import timedelta

from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

THIS_DIR = os.path.dirname(__file__)
PROJECT_ROOT = os.path.abspath(os.path.join(THIS_DIR, ".."))
INGEST_SCRIPT = os.path.join(PROJECT_ROOT, "scripts", "ingest_arc_reactor_data.py")

default_args = {
    "owner": "stark",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="arc_reactor_ingestion",
    default_args=default_args,
    description="Ingestion horaire des télémétries Arc Reactor",
    schedule_interval="0 * * * *",
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
) as dag:

    spark_ingest = SparkSubmitOperator(
        task_id="spark_submit_arc_ingest",
        application=INGEST_SCRIPT,
        name="spark_arc_ingest",
        conn_id="spark_default",
        packages="io.delta:delta-core_2.12:2.4.0",
    )

    spark_ingest
