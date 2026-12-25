from datetime import UTC, datetime, timedelta

from reliability.adapters import RunRecord, store
from reliability.tracking import Check, Connection

START = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
END = START + timedelta(minutes=5)


def test_a_run_is_updated_when_it_is_imported_again(admin: Connection) -> None:
    store(admin, [RunRecord("1", "sales", START)], freshness=True)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)
    finished = RunRecord("1", "sales", START, END, checks=[Check("unique", "error", True)])
    store(admin, [finished], freshness=True)
    store(admin, [finished], freshness=True)
    assert admin.execute("SELECT status, ended_at FROM ops.pipeline_run").fetchall() == [("success", END)]
    assert admin.execute("SELECT count(*) FROM ops.quality_result").fetchone() == (1,)


def test_freshness_follows_the_start_of_successful_runs_only(admin: Connection) -> None:
    failed = RunRecord("2", "sales", END, END, error_type="DRIVER_ERROR")
    store(admin, [RunRecord("1", "sales", START, END), failed], freshness=True)
    assert admin.execute("SELECT loaded_through FROM ops.dataset_freshness").fetchall() == [(START,)]


def test_freshness_can_be_left_alone(admin: Connection) -> None:
    store(admin, [RunRecord("1", "sales", START, END)], freshness=False)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)


def test_a_run_that_built_nothing_does_not_move_freshness(admin: Connection) -> None:
    store(admin, [RunRecord("1", "sales", START, END, proves_freshness=False)], freshness=True)
    assert admin.execute("SELECT count(*) FROM ops.dataset_freshness").fetchone() == (0,)
