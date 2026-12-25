"""Bring the runs of other platforms into the ops tables, so that the same exporter, rules and dashboard
cover them. Each adapter turns the platform's own run records into `RunRecord`s; `store` writes them.

The Databricks and Azure Data Factory adapters follow the documented table schemas and are tested with
records of that shape. They have not been run against a live workspace.
"""

import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime

from reliability.tracking import Check, Connection

NAMESPACE = uuid.UUID("5b0f3a3e-6a0f-4a55-9a55-0c3b7f1d2e10")


@dataclass(frozen=True)
class RunRecord:
    """One run of an external pipeline. `ended_at` is None while it is still running."""

    external_id: str
    pipeline: str
    started_at: datetime
    ended_at: datetime | None = None
    error_type: str | None = None
    error_message: str | None = None
    rows_written: int | None = None
    checks: Sequence[Check] = ()
    proves_freshness: bool = True  # False if the run succeeded without building all the data

    @property
    def run_id(self) -> uuid.UUID:
        """The same external run always gets the same id, so importing twice changes nothing."""
        return uuid.uuid5(NAMESPACE, f"{self.pipeline}/{self.external_id}")

    @property
    def status(self) -> str:
        if self.ended_at is None:
            return "running"
        return "failed" if self.error_type else "success"


def store(conn: Connection, records: Iterable[RunRecord], *, freshness: bool) -> int:
    """Insert or update the runs. Returns how many were stored.

    With `freshness`, a successful run moves `loaded_through` to its START. Nobody but the pipeline knows
    how far it really read, and the start is the latest moment that is certainly not a promise too much.
    """
    stored = 0
    with conn.transaction():
        for record in records:
            _store_run(conn, record)
            if freshness and record.status == "success" and record.proves_freshness:
                _advance_freshness(conn, record)
            stored += 1
    return stored


def _store_run(conn: Connection, record: RunRecord) -> None:
    conn.execute(
        """
        INSERT INTO ops.pipeline_run
               (run_id, pipeline, started_at, ended_at, status, rows_written, error_type, error_message)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (run_id) DO UPDATE
           SET ended_at = EXCLUDED.ended_at, status = EXCLUDED.status, rows_written = EXCLUDED.rows_written,
               error_type = EXCLUDED.error_type, error_message = EXCLUDED.error_message
        """,
        (
            record.run_id,
            record.pipeline,
            record.started_at,
            record.ended_at,
            record.status,
            record.rows_written,
            record.error_type,
            record.error_message,
        ),
    )
    with conn.cursor() as cursor:
        cursor.executemany(
            """
            INSERT INTO ops.quality_result (run_id, check_name, severity, passed) VALUES (%s, %s, %s, %s)
            ON CONFLICT (run_id, check_name) DO UPDATE SET passed = EXCLUDED.passed
            """,
            [(record.run_id, check.name, check.severity, check.passed) for check in record.checks],
        )


def _advance_freshness(conn: Connection, record: RunRecord) -> None:
    conn.execute(
        """
        INSERT INTO ops.dataset_freshness AS f (dataset, loaded_through) VALUES (%s, %s)
        ON CONFLICT (dataset) DO UPDATE
           SET loaded_through = GREATEST(f.loaded_through, EXCLUDED.loaded_through), updated_at = now()
        """,
        (record.pipeline, record.started_at),
    )
