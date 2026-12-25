"""Run log, freshness and structured logs for a pipeline.

The rule that matters: the data, the freshness mark, the check results and the word "success" are
committed in one transaction. The log can therefore never claim something that was rolled back.
"""

import logging
import sys
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

import psycopg
import structlog
from structlog.tracebacks import ExceptionDictTransformer

Connection = psycopg.Connection[tuple[Any, ...]]
Severity = Literal["error", "warn"]


class PipelineAlreadyRunning(RuntimeError):
    """Another process is loading the same dataset."""


@dataclass(frozen=True)
class Check:
    """The result of one data quality check."""

    name: str
    severity: Severity
    passed: bool


@dataclass(frozen=True)
class LoadResult:
    """What a load function reports back.

    `loaded_through` means "the source was read completely up to this moment", even when there was
    nothing new. It is not the timestamp of the newest row: with that, a quiet night looks like an outage.
    """

    loaded_through: datetime
    rows_read: int
    rows_written: int
    rows_rejected: int = 0
    checks: Sequence[Check] = ()
    after_commit: Sequence[Callable[[], None]] = field(default=(), repr=False)


@dataclass(frozen=True)
class Run:
    """What a load function receives."""

    run_id: uuid.UUID
    pipeline: str
    conn: Connection
    log: structlog.stdlib.BoundLogger


def configure_logging() -> None:
    """One JSON object per line on standard output."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            # Without the local variables: one of them is the connection string with the password.
            structlog.processors.ExceptionRenderer(ExceptionDictTransformer(show_locals=False)),
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
    )


def run_pipeline(pipeline: str, dsn: str, load: Callable[[Run], LoadResult]) -> LoadResult:
    """Run `load` in one transaction and record the outcome, whatever it is."""
    configure_logging()
    run_id = uuid.uuid4()
    log: structlog.stdlib.BoundLogger = structlog.get_logger().bind(pipeline=pipeline, run_id=str(run_id))

    with psycopg.connect(dsn, autocommit=True, application_name=f"pipeline-{pipeline}") as conn:
        _take_lock(conn, pipeline)
        _close_abandoned_runs(conn, pipeline, log)
        conn.execute(
            "INSERT INTO ops.pipeline_run (run_id, pipeline, started_at, status) VALUES (%s, %s, %s, 'running')",
            (run_id, pipeline, datetime.now(UTC)),
        )
        log.info("run started")
        try:
            with conn.transaction():
                result = load(Run(run_id, pipeline, conn, log))
                _record_success(conn, run_id, pipeline, result)
        except BaseException as error:  # also a timeout or a stop signal: the log must not say "running"
            _record_failure(conn, dsn, run_id, error)
            log.exception("run failed", error_type=type(error).__name__)
            raise

        log.info(
            "run succeeded",
            rows_read=result.rows_read,
            rows_written=result.rows_written,
            rows_rejected=result.rows_rejected,
            failed_checks=[check.name for check in result.checks if not check.passed],
            loaded_through=result.loaded_through.isoformat(),
        )
        if result.after_commit:
            _finish(conn, run_id, result.after_commit)
    return result


def _finish(conn: Connection, run_id: uuid.UUID, actions: Sequence[Callable[[], None]]) -> None:
    """Move the loaded files away. The run stays a success if that fails, because the data is committed. But the
    next run then reads the same files again, and its row count hides that the source may have gone silent."""
    moved = False
    try:
        for action in actions:
            action()
        moved = True
    finally:
        _record_checks(conn, run_id, [Check("files_moved", "warn", moved)])


def _take_lock(conn: Connection, pipeline: str) -> None:
    """Allow one writer per pipeline. PostgreSQL frees the lock when the connection dies."""
    row = conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0))", (pipeline,)).fetchone()
    if row is None or not row[0]:
        raise PipelineAlreadyRunning(pipeline)


def _close_abandoned_runs(conn: Connection, pipeline: str, log: structlog.stdlib.BoundLogger) -> None:
    """A killed process cannot write its own ending. We hold the lock, so whatever still says "running" is dead."""
    closed = conn.execute(
        """
        UPDATE ops.pipeline_run
           SET status = 'failed', ended_at = clock_timestamp(), error_type = 'Abandoned',
               error_message = 'The process disappeared without a result. Closed by the next run.'
         WHERE pipeline = %s AND status = 'running'
        """,
        (pipeline,),
    ).rowcount
    if closed:
        log.warning("closed abandoned runs", count=closed)


def _record_checks(conn: Connection, run_id: uuid.UUID, checks: Sequence[Check]) -> None:
    with conn.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO ops.quality_result (run_id, check_name, severity, passed) VALUES (%s, %s, %s, %s)",
            [(run_id, check.name, check.severity, check.passed) for check in checks],
        )


def _record_success(conn: Connection, run_id: uuid.UUID, pipeline: str, result: LoadResult) -> None:
    _record_checks(conn, run_id, result.checks)
    conn.execute(
        """
        INSERT INTO ops.dataset_freshness AS f (dataset, loaded_through) VALUES (%s, %s)
        ON CONFLICT (dataset) DO UPDATE
           SET loaded_through = GREATEST(f.loaded_through, EXCLUDED.loaded_through), updated_at = now()
        """,
        (pipeline, result.loaded_through),
    )
    conn.execute(
        """
        UPDATE ops.pipeline_run
           SET status = 'success', ended_at = clock_timestamp(),
               rows_read = %s, rows_written = %s, rows_rejected = %s
         WHERE run_id = %s
        """,
        (result.rows_read, result.rows_written, result.rows_rejected, run_id),
    )


def _record_failure(conn: Connection, dsn: str, run_id: uuid.UUID, error: BaseException) -> None:
    """Mark the run as failed. Uses a new connection if the failure took the old one with it.

    A run that is no longer "running" was committed, and only the answer got lost. It stays a success.
    """
    statement = """
        UPDATE ops.pipeline_run
           SET status = 'failed', ended_at = clock_timestamp(), error_type = %s, error_message = %s
         WHERE run_id = %s AND status = 'running'
    """
    values = (type(error).__name__, str(error)[:2000], run_id)
    try:
        conn.execute(statement, values)
    except psycopg.Error:
        try:
            with psycopg.connect(dsn, autocommit=True, connect_timeout=5) as fresh:
                fresh.execute(statement, values)
        except psycopg.Error:  # the database is gone; keep the first error, it is the useful one
            structlog.get_logger().error("could not record the failure", run_id=str(run_id))
