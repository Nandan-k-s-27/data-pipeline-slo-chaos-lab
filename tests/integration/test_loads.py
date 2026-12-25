from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from drills.reconcile import Reconciliation, reconcile
from pipelines.customers.load import SnapshotMissing, SnapshotTooSmall
from pipelines.customers.load import load as load_customers
from pipelines.orders.load import load as load_orders
from pipelines.payments.load import load as load_payments
from pipelines.simulator import CUSTOMERS, ORDERS_PER_FILE, emit_order_batch, emit_payments, emit_snapshot, redeliver
from reliability.tracking import Connection, LoadResult, run_pipeline

QUARANTINED = "no_quarantined_files"
NOW = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
CLEAN = Reconciliation(lost=0, duplicated=0)


def test_orders_are_loaded_once_and_the_file_is_archived(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    name = emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_read == ORDERS_PER_FILE
    assert (landing / "orders" / "archive" / name).exists()
    assert reconcile(admin, "orders") == CLEAN


def test_loading_the_same_file_again_changes_nothing(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    name = emit_order_batch(admin, NOW)
    run_pipeline("orders", pipeline_dsn, load_orders)
    before = admin.execute("SELECT * FROM data.daily_sales").fetchall()
    redeliver(admin, name)
    run_pipeline("orders", pipeline_dsn, load_orders)
    assert admin.execute("SELECT * FROM data.daily_sales").fetchall() == before
    assert reconcile(admin, "orders") == CLEAN


def test_bad_rows_are_kept_apart_and_good_ones_loaded(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    for _ in range(10):  # one row in a hundred is invalid
        emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_rejected > 0
    assert admin.execute("SELECT count(*) FROM ops.rejected_row").fetchone() == (result.rows_rejected,)
    assert reconcile(admin, "orders") == CLEAN


def test_reconciliation_finds_a_missing_order_and_a_double_count(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    emit_order_batch(admin, NOW)
    run_pipeline("orders", pipeline_dsn, load_orders)
    admin.execute("DELETE FROM data.orders WHERE order_id = (SELECT min(order_id) FROM data.orders)")
    assert reconcile(admin, "orders") == Reconciliation(lost=1, duplicated=1)


def test_payments_catch_up_after_missed_runs(admin: Connection, pipeline_dsn: str) -> None:
    emit_payments(admin, [NOW])
    run_pipeline("payments", pipeline_dsn, load_payments)
    emit_payments(admin, [NOW + timedelta(seconds=s) for s in range(100)])
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 100
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 0
    assert reconcile(admin, "payments") == CLEAN


def test_a_payment_that_happened_long_ago_but_arrives_late_is_loaded(admin: Connection, pipeline_dsn: str) -> None:
    emit_payments(admin, [NOW])
    run_pipeline("payments", pipeline_dsn, load_payments)
    emit_payments(admin, [NOW - timedelta(days=1)])
    assert run_pipeline("payments", pipeline_dsn, load_payments).rows_read == 1


def test_customers_who_left_become_inactive(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    for days in (0, 1):
        emit_snapshot(admin, NOW + timedelta(days=days))
        run_pipeline("customers", pipeline_dsn, load_customers)
    counts = dict(admin.execute("SELECT is_active, count(*) FROM data.customers GROUP BY 1").fetchall())
    assert counts == {True: CUSTOMERS - CUSTOMERS // 50, False: CUSTOMERS // 50}


def test_a_tiny_snapshot_does_not_deactivate_everybody(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    emit_snapshot(admin, NOW)
    run_pipeline("customers", pipeline_dsn, load_customers)
    tiny = "customer_id,name,city,segment\n1,A,Pune,retail\n"
    (landing / "customers" / "customers_20261224T100000Z.csv").write_text(tiny)
    with pytest.raises(SnapshotTooSmall):
        run_pipeline("customers", pipeline_dsn, load_customers)
    active = admin.execute("SELECT count(*) FROM data.customers WHERE is_active").fetchone()
    assert active is not None
    assert active[0] > 1


def test_a_missing_snapshot_is_a_failure_and_not_fresh_data(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    with pytest.raises(SnapshotMissing):
        run_pipeline("customers", pipeline_dsn, load_customers)


def failed_checks(result: LoadResult) -> set[str]:
    return {check.name for check in result.checks if not check.passed}


def test_a_damaged_file_is_set_aside_and_the_others_load(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    broken = emit_order_batch(admin, NOW, keep_share=0.5)
    emit_order_batch(admin, NOW)
    result = run_pipeline("orders", pipeline_dsn, load_orders)
    assert result.rows_read == ORDERS_PER_FILE
    assert failed_checks(result) == {QUARANTINED}
    assert (landing / "orders" / "quarantine" / broken).exists()
    assert reconcile(admin, "orders") == Reconciliation(lost=ORDERS_PER_FILE, duplicated=0)


def test_the_check_keeps_failing_until_the_file_arrives_again(
    admin: Connection, pipeline_dsn: str, landing: Path
) -> None:
    broken = emit_order_batch(admin, NOW, keep_share=0.5)
    for _ in range(2):  # the second run sees no damaged file, but the data is still missing
        assert QUARANTINED in failed_checks(run_pipeline("orders", pipeline_dsn, load_orders))
    redeliver(admin, broken)
    assert failed_checks(run_pipeline("orders", pipeline_dsn, load_orders)) == set()
    assert reconcile(admin, "orders") == CLEAN


def test_a_file_without_a_required_column_is_set_aside(admin: Connection, pipeline_dsn: str, landing: Path) -> None:
    pq.write_table(pa.table({"order_id": [1]}), landing / "orders" / "orders_wrong.parquet")
    assert failed_checks(run_pipeline("orders", pipeline_dsn, load_orders)) == {QUARANTINED}


def payments_run(admin: Connection, pipeline_dsn: str, rows: int) -> bool:
    """Load that many new payments. Returns whether the volume check passed."""
    emit_payments(admin, [NOW] * rows)
    return not failed_checks(run_pipeline("payments", pipeline_dsn, load_payments))


def test_a_silent_source_fails_the_volume_check_although_every_run_succeeds(
    admin: Connection, pipeline_dsn: str
) -> None:
    assert all(payments_run(admin, pipeline_dsn, 20) for _ in range(6))
    assert payments_run(admin, pipeline_dsn, 0), "one quiet run is not an incident"
    assert payments_run(admin, pipeline_dsn, 0), "20 of 60 usual rows is still above 30%"
    assert not payments_run(admin, pipeline_dsn, 0)
    assert payments_run(admin, pipeline_dsn, 80), "the late delivery closes the incident"


def test_a_new_pipeline_has_nothing_to_compare_with(admin: Connection, pipeline_dsn: str) -> None:
    assert payments_run(admin, pipeline_dsn, 20)
    assert payments_run(admin, pipeline_dsn, 0)
