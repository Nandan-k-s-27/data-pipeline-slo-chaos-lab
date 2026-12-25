"""How the three DAGs are built. Airflow only schedules; the work is in each load module."""

from collections.abc import Callable
from datetime import timedelta
from typing import Any

from airflow.sdk import DAG, task

from reliability.settings import dsn, scaled
from reliability.tracking import LoadResult, Run, run_pipeline


def pipeline_dag(
    name: str,
    every: timedelta,
    load: Callable[[Run], LoadResult],
    *,
    retries: int = 1,
    retry_delay: timedelta = timedelta(minutes=1),
) -> Any:
    with DAG(
        dag_id=name,
        schedule=scaled(every),
        catchup=False,  # every load reads the whole backlog, so one late run replaces all missed ones
        max_active_runs=1,
        is_paused_upon_creation=False,
        default_args={
            "retries": retries,
            "retry_delay": scaled(retry_delay),
            "execution_timeout": scaled(timedelta(minutes=15)),
        },
        tags=["lab"],
    ) as dag:

        @task(task_id="load")
        def run() -> None:
            run_pipeline(name, dsn(), load)

        run()
    return dag
