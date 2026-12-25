"""Drill 2: an upload breaks off and leaves half a Parquet file in the landing area."""

import time
from typing import Any

from drills.lab import Lab
from drills.runner import Drill


def inject(lab: Lab) -> str:
    return lab.compose("exec", "-T", "source", "python", "-m", "pipelines.simulator", "emit-truncated")


# After an interrupted injection nobody knows the name of the damaged file. It is among the latest ones, or already
# in quarantine. Sending healthy files again as well does no harm.
CANDIDATES = """
SELECT file_name FROM source.order_batch AS b
 WHERE emitted_at > now() - interval '2 minutes'
    OR EXISTS (SELECT 1 FROM ops.quarantined_file AS q
                WHERE q.dataset = 'orders' AND q.file_name = b.file_name AND q.resolved_at IS NULL)
 ORDER BY batch_id
"""


SETTLE = 5  # seconds. Ctrl+C ends the local docker command, and what it started in the container may go on


def repair(lab: Lab, file_name: str) -> None:
    """The source sends the same file again, complete."""
    names = [file_name]
    if not file_name:
        time.sleep(SETTLE)
        names = [row[0] for row in lab.rows(CANDIDATES)]
    for name in names:
        lab.compose("exec", "-T", "source", "python", "-m", "pipelines.simulator", "redeliver", name)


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
