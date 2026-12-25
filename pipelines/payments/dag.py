"""Airflow DAG for payments, every 5 minutes."""

from datetime import timedelta

from pipelines.payments.load import load
from pipelines.schedule import pipeline_dag

dag = pipeline_dag("payments", timedelta(minutes=5), load)
