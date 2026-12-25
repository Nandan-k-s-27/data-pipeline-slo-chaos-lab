from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime

import psycopg
import pytest

from reliability.tracking import Check, Connection, LoadResult, PipelineAlreadyRunning, Run, run_pipeline

NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)


def nothing_new(run: Run) -> LoadResult:
    return LoadResult(loaded_through=NOW, rows_read=0, rows_written=0, checks=[Check("volume", "warn", False)])


def test_success_records_run_freshness_and_checks(admin: Connection, pipeline_dsn: str) -> None:
    run_pipeline("orders", pipeline_dsn, nothing_new)
    assert admin.execute("SELECT pipeline, status, rows_read FROM ops.pipeline_run").fetchall() == [
        ("orders", "success", 0)
    ]
    assert admin.execute("SELECT loaded_through FROM ops.dataset_freshness").fetchall() == [(NOW,)]
    assert admin.execute("SELECT check_name, passed FROM ops.quality_result").fetchall() == [("volume", False)]


def test_a_failure_rolls_the_data_back_and_does_not_move_freshness(admin: Connection, pipeline_dsn: str) -> None:
    def fails_halfway(run: Run) -> LoadResult:
        run.conn.execute("INSERT INTO data.daily_sales VALUES ('2026-12-23', 1, 10)")
        raise ValueError("bad value")

    with pytest.raises(ValueError, match="bad value"):
        run_pipeline("orders", pipeline_dsn, fails_halfway)
    assert admin.execute("SELECT count(*) FROM data.daily_sales").fetchone() == (0,)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)
    assert admin.execute("SELECT status, error_type, error_message FROM ops.pipeline_run").fetchall() == [
        ("failed", "ValueError", "bad value")
    ]


def test_a_failure_is_recorded_even_when_the_connection_died(admin: Connection, pipeline_dsn: str) -> None:
    def loses_connection(run: Run) -> LoadResult:
        admin.execute("SELECT pg_terminate_backend(%s)", (run.conn.info.backend_pid,))
        run.conn.execute("SELECT 1")
        raise AssertionError("not reached")

    with pytest.raises(psycopg.OperationalError):
        run_pipeline("orders", pipeline_dsn, loses_connection)
    assert admin.execute("SELECT status, error_type FROM ops.pipeline_run").fetchall() == [("failed", "AdminShutdown")]


def test_freshness_never_moves_backwards(admin: Connection, pipeline_dsn: str) -> None:
    run_pipeline("orders", pipeline_dsn, nothing_new)
    run_pipeline("orders", pipeline_dsn, lambda run: LoadResult(datetime(2026, 1, 1, tzinfo=UTC), 0, 0))
    assert admin.execute("SELECT loaded_through FROM ops.dataset_freshness").fetchone() == (NOW,)


def test_two_loads_of_one_dataset_cannot_overlap(admin: Connection, pipeline_dsn: str) -> None:
    def starts_a_second_one(run: Run) -> LoadResult:
        with pytest.raises(PipelineAlreadyRunning):
            run_pipeline("orders", pipeline_dsn, nothing_new)
        return nothing_new(run)

    run_pipeline("orders", pipeline_dsn, starts_a_second_one)
    assert admin.execute("SELECT count(*) FROM ops.pipeline_run").fetchone() == (1,)


def test_the_word_success_is_committed_together_with_the_data(admin: Connection, pipeline_dsn: str) -> None:
    def looks_from_outside(run: Run) -> LoadResult:
        assert admin.execute("SELECT status FROM ops.pipeline_run").fetchone() == ("running",)
        return nothing_new(run)

    run_pipeline("orders", pipeline_dsn, looks_from_outside)


def test_a_run_whose_process_was_killed_is_closed_by_the_next_one(admin: Connection, pipeline_dsn: str) -> None:
    admin.execute(
        "INSERT INTO ops.pipeline_run (run_id, pipeline, started_at, status) VALUES "
        "(gen_random_uuid(), 'orders', now(), 'running'), (gen_random_uuid(), 'payments', now(), 'running')"
    )
    run_pipeline("orders", pipeline_dsn, nothing_new)
    rows = admin.execute("SELECT pipeline, status, error_type FROM ops.pipeline_run ORDER BY 1, 2").fetchall()
    assert rows == [
        ("orders", "failed", "Abandoned"),
        ("orders", "success", None),
        ("payments", "running", None),  # another pipeline may really be running
    ]


def test_an_error_after_the_commit_does_not_relabel_the_run(
    admin: Connection, pipeline_dsn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The server committed, and the connection was lost before the answer arrived."""
    real = psycopg.Connection.transaction

    @contextmanager
    def loses_the_answer(self: Connection) -> Iterator[None]:
        with real(self):
            yield
        raise psycopg.OperationalError("connection lost")

    monkeypatch.setattr(psycopg.Connection, "transaction", loses_the_answer)
    with pytest.raises(psycopg.OperationalError):
        run_pipeline("orders", pipeline_dsn, nothing_new)
    assert admin.execute("SELECT status, error_type FROM ops.pipeline_run").fetchall() == [("success", None)]


def test_files_that_cannot_be_moved_away_are_visible(admin: Connection, pipeline_dsn: str) -> None:
    def run_with(action: Callable[[], None]) -> None:
        run_pipeline("orders", pipeline_dsn, lambda run: LoadResult(NOW, 1, 1, after_commit=[action]))

    def disk_is_read_only() -> None:
        raise PermissionError("read-only")

    with pytest.raises(PermissionError):
        run_with(disk_is_read_only)
    run_with(lambda: None)
    checks = """
        SELECT r.status, q.check_name, q.severity, q.passed
          FROM ops.quality_result AS q JOIN ops.pipeline_run AS r USING (run_id) ORDER BY r.started_at
    """
    assert admin.execute(checks).fetchall() == [
        ("success", "files_moved", "warn", False),
        ("success", "files_moved", "warn", True),
    ]


def test_a_failure_does_not_write_the_password_into_the_log(
    admin: Connection, pipeline_dsn: str, capsys: pytest.CaptureFixture[str]
) -> None:
    def fails(run: Run) -> LoadResult:
        raise ValueError("bad value")

    with pytest.raises(ValueError, match="bad value"):
        run_pipeline("orders", pipeline_dsn, fails)
    log = capsys.readouterr().out
    assert "fails" in log, "the traceback is still there"
    assert "password=" in pipeline_dsn
    assert "password=" not in log
