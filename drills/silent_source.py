"""Drill 4: the source stops producing. Every job stays green and the data is still wrong."""

from typing import Any

from drills.lab import Lab
from drills.runner import Drill


def inject(lab: Lab) -> str:
    lab.compose("stop", "--timeout", "1", "source")
    return ""


def repair(lab: Lab, _: str) -> None:
    """The source restarts and delivers late what it should have delivered during the silence."""
    lab.compose("start", "source")


def healed(lab: Lab) -> bool:
    """Payments that happened in the last few seconds have reached the readers again."""
    return bool(lab.rows("SELECT 1 FROM data.payments WHERE event_time > now() - interval '45 seconds' LIMIT 1"))


def evidence(lab: Lab, _: str) -> dict[str, Any]:
    rows = lab.rows(
        """
        SELECT count(*) FILTER (WHERE status = 'success'), count(*) FILTER (WHERE status = 'failed')
          FROM (SELECT status FROM ops.pipeline_run
                 WHERE pipeline = 'payments' AND coalesce(rows_read, 0) = 0
                 ORDER BY started_at DESC LIMIT 100) AS silent
        """
    )
    return {"empty_runs_reported_as_success": rows[0][0], "empty_runs_reported_as_failed": rows[0][1]}


DRILL = Drill(
    number=4,
    name="silent-source",
    title="Source is silent",
    dataset="payments",
    expected=(
        {"alertname": "QualityCheckFailing", "pipeline": "payments"},
        {"alertname": "FreshnessBudgetFastBurn", "dataset": "payments"},
    ),
    inject=inject,
    repair=repair,
    healed=healed,
    evidence=evidence,
    limit=300,  # one production hour
    what_changed="New check: volume of the last three runs against the usual volume",
)
