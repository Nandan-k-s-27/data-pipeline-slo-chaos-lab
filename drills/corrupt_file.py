"""Drill 2: an upload breaks off and leaves half a Parquet file in the landing area."""

from typing import Any

from drills.lab import Lab
from drills.runner import Drill


def inject(lab: Lab) -> str:
    return lab.compose("exec", "-T", "source", "python", "-m", "pipelines.simulator", "emit-truncated")


def repair(lab: Lab, file_name: str) -> None:
    """The source sends the same file again, complete."""
    lab.compose("exec", "-T", "source", "python", "-m", "pipelines.simulator", "redeliver", file_name)


def evidence(lab: Lab, file_name: str) -> dict[str, Any]:
    """Did the damaged file stop the healthy files that arrived after it?"""
    later = lab.rows(
        """
        SELECT count(*), count(*) FILTER (WHERE EXISTS (
                 SELECT 1 FROM data.orders AS o WHERE o.order_id BETWEEN b.first_order_id AND b.last_order_id))
          FROM source.order_batch AS b
         WHERE b.file_name > %(name)s
        """,
        {"name": file_name},
    )
    arrived, loaded = later[0]
    return {"file": file_name, "later_files_arrived": arrived, "later_files_loaded": loaded}


DRILL = Drill(
    number=2,
    name="corrupt-file",
    title="Corrupt file",
    dataset="orders",
    expected=(
        {"alertname": "QualityCheckFailing", "pipeline": "orders"},
        {"alertname": "PipelineFailing", "pipeline": "orders"},
        {"alertname": "FreshnessBudgetFastBurn", "dataset": "orders"},
    ),
    inject=inject,
    repair=repair,
    evidence=evidence,
    what_changed="Damaged files are quarantined, and the check fails until a good copy has loaded",
)
