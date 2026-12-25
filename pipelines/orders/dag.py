"""Airflow DAG for orders, every 15 minutes."""

from datetime import timedelta

from pipelines.orders.load import load
from pipelines.schedule import pipeline_dag

dag = pipeline_dag("orders", timedelta(minutes=15), load)
