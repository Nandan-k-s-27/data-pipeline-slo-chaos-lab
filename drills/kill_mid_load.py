"""Drill 1: the machine that runs the job dies halfway through a load."""

from drills.lab import Lab, wait_until
from drills.runner import Drill

# The load writes the orders first and the daily totals after them. Holding a lock on the totals
# stops it exactly between the two, with half of its work done and nothing committed.
WAITING_FOR_LOCK = """
SELECT 1 FROM pg_stat_activity
 WHERE application_name = 'pipeline-orders' AND wait_event_type = 'Lock'
"""


def inject(lab: Lab) -> str:
    with lab.database(autocommit=False) as conn:
        conn.execute("LOCK TABLE data.daily_sales IN EXCLUSIVE MODE")
        wait_until(lambda: bool(lab.rows(WAITING_FOR_LOCK)), 240, "a load is halfway", poll=0.5)
        lab.compose("kill", "airflow")
        conn.rollback()
    return ""


def repair(lab: Lab, _: str) -> None:
    lab.compose("start", "airflow")


def evidence(lab: Lab, _: str) -> dict[str, object]:
    rows = lab.rows("SELECT status, count(*) FROM ops.pipeline_run WHERE pipeline = 'orders' GROUP BY status")
    return {"orders_runs_by_status": dict(rows)}


DRILL = Drill(
    number=1,
    name="kill-mid-load",
    title="Job killed halfway",
    dataset="orders",
    expected=(
        {"alertname": "PipelineRunStuck", "pipeline": "orders"},
        {"alertname": "FreshnessBudgetFastBurn", "dataset": "orders"},
    ),
    inject=inject,
    repair=repair,
    evidence=evidence,
    what_changed="New alert: a run that takes far longer than usual. The next run closes the dead one",
)
