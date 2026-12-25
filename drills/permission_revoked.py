"""Drill 3: somebody tidies up permissions and takes INSERT away from the pipeline."""

from typing import Any

from drills.lab import Lab
from drills.runner import Drill


def inject(lab: Lab) -> str:
    with lab.database() as conn:
        conn.execute("REVOKE INSERT ON data.payments FROM pipeline")
    return ""


def repair(lab: Lab, _: str) -> None:
    with lab.database() as conn:
        conn.execute("GRANT INSERT ON data.payments TO pipeline")


def evidence(lab: Lab, _: str) -> dict[str, Any]:
    latest = lab.rows(
        """
        SELECT error_type FROM ops.pipeline_run
         WHERE pipeline = 'payments' AND ended_at IS NOT NULL ORDER BY started_at DESC LIMIT 1
        """
    )
    backlog = lab.rows(
        "SELECT (SELECT max(payment_seq) FROM source.payment) - (SELECT max(payment_seq) FROM data.payments)"
    )
    return {"error_type": latest[0][0], "backlog_rows": backlog[0][0]}


DRILL = Drill(
    number=3,
    name="permission-revoked",
    title="Permission revoked",
    dataset="payments",
    expected=(
        {"alertname": "PipelineFailing", "pipeline": "payments"},
        {"alertname": "FreshnessBudgetFastBurn", "dataset": "payments"},
    ),
    inject=inject,
    repair=repair,
    evidence=evidence,
    what_changed="New alert: three failed runs in a row, with the error type in the text",
)
