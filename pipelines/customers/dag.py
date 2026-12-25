"""Airflow DAG for customers, every day."""

from datetime import timedelta

from pipelines.customers.load import load
from pipelines.schedule import pipeline_dag

# The other pipelines run again within minutes, and that is their retry. This one would wait a day and
# break its 26-hour promise, so it keeps trying for 80 minutes, of the one to two hours it has to spare.
dag = pipeline_dag("customers", timedelta(days=1), load, retries=8, retry_delay=timedelta(minutes=10))
